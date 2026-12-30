//! The decision log of a request: every authorization decision made for it.
//!
//! The checks (`are_allowed_*`) write to the log, each decision once the authorizer or a rule of
//! Lakekeeper has answered. A check takes a [`DecidingRequest`] in place of the request metadata,
//! so it cannot run without saying where its decisions go. A guard (`require_*`) adds what only
//! it knows: the role of each question, and which answers had no effect.
//!
//! The log holds all decisions. What a record shows of them is chosen in one place, by
//! [`assemble`](crate::service::events::record_assembler::assemble). Nothing reads the log to
//! decide.

use std::{
    collections::HashSet,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU32, Ordering},
    },
};

use super::{ActionDescriptor, AuthorizationDecision, EventAction, ReadsGrants, UserOrRoleId};
use crate::{
    api::RequestMetadata,
    service::events::{
        Authorization, AuthorizationPurpose,
        context::{EntityDescriptor, ManagementAction},
    },
};

/// Why the code asked a question. A question that fits two roles has the first in this order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum DecisionRole {
    /// The action the request asked for. In a batch check, one check.
    Requested,
    /// The request also needs a "yes" to it, such as whether the caller can see the object.
    Required,
    /// Needed too, and asked again with the same answer by thousands of requests in a row, such
    /// as the use of the warehouse for each signed request of a query.
    Routine,
    /// Needed too, and asked on each object the request names, mostly with the same answer, such
    /// as whether the caller of a batch check may inspect another principal's permissions.
    PerObject,
    /// It only shapes the answer. A "no" does not refuse the request.
    Extra,
    /// Whether a listing shows one of its objects.
    Listed,
}

impl DecisionRole {
    /// The purpose of an entry with this role.
    pub(crate) fn purpose(self) -> AuthorizationPurpose {
        match self {
            Self::Requested => AuthorizationPurpose::Requested,
            Self::Required | Self::Routine | Self::PerObject => AuthorizationPurpose::Required,
            Self::Extra | Self::Listed => AuthorizationPurpose::Response,
        }
    }
}

/// An action to ask the authorizer, with the name its decision is logged under.
#[derive(Debug, Clone)]
pub struct AskedAction<A> {
    pub(super) action: A,
    pub(super) recorded_as: ActionDescriptor,
    role: DecisionRole,
}

impl<A> AskedAction<A> {
    /// `action`, an action only the authorizer knows, logged as `recorded_as`.
    #[must_use]
    pub fn named(action: A, recorded_as: ActionDescriptor) -> Self {
        Self {
            action,
            recorded_as,
            role: DecisionRole::Requested,
        }
    }

    /// The same action, asked because the request needs it for another one.
    #[must_use]
    pub fn required(mut self) -> Self {
        self.role = self.role.max(DecisionRole::Required);
        self
    }

    /// The same action, whose answer only shapes the answer of the request.
    #[must_use]
    pub fn extra(mut self) -> Self {
        self.role = self.role.max(DecisionRole::Extra);
        self
    }

    /// The same question without the authorizer's action, for a refusal by a rule.
    #[must_use]
    pub(super) fn name_only(&self) -> AskedAction<()> {
        AskedAction {
            action: (),
            recorded_as: self.recorded_as.clone(),
            role: self.role,
        }
    }

    /// The action as its entry names it.
    #[must_use]
    pub fn recorded_as(&self) -> &ActionDescriptor {
        &self.recorded_as
    }
}

impl<A: ReadsGrants> ReadsGrants for AskedAction<A> {
    fn reads_grants(&self) -> bool {
        self.action.reads_grants()
    }
}

/// An action logged under its own name and context.
impl<A, T: EventAction + Into<A>> From<T> for AskedAction<A> {
    fn from(action: T) -> Self {
        let recorded_as = action.action_descriptor();
        Self::named(action.into(), recorded_as)
    }
}

/// Where a decision stands in the request: the steps it was made in, then its number. Steps that
/// run at the same time are opened in request order before they start, so the order of the log
/// does not depend on which answer comes first.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Position(Vec<u32>);

impl Position {
    fn is_in(&self, step: &[u32]) -> bool {
        self.0.starts_with(step)
    }
}

/// One decision of a request.
#[derive(Clone, Debug)]
pub(crate) struct LoggedDecision {
    position: Position,
    pub(crate) role: DecisionRole,
    /// Whether the answer had an effect on the request. An answer has none if another one, asked
    /// at the same time, ended the request, or stood in for it.
    pub(crate) had_effect: bool,
    /// The question and its answer.
    pub(crate) decision: Authorization,
}

/// Every decision made for one request, since its last record.
#[derive(Debug, Default)]
pub struct DecisionLog {
    decisions: Mutex<Vec<LoggedDecision>>,
    /// The number of the next decision or step.
    next: AtomicU32,
}

impl DecisionLog {
    fn lock(&self) -> MutexGuard<'_, Vec<LoggedDecision>> {
        // Each write to the list is complete, so a panic elsewhere leaves it usable.
        self.decisions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn next(&self) -> u32 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    /// Adds the decisions of `other`, for a record of its own that repeats them, each at least as
    /// a required one.
    pub(crate) fn repeat_as_required(&self, other: &Self) {
        let mut repeated = other.lock().clone();
        repeated.sort_by(|a, b| a.position.cmp(&b.position));
        for logged in &mut repeated {
            logged.position = Position(vec![self.next()]);
            logged.role = logged.role.max(DecisionRole::Required);
        }
        self.lock().extend(repeated);
    }

    /// The decisions since the last record, in request order. The log is empty afterwards.
    pub(crate) fn take(&self) -> Vec<LoggedDecision> {
        let mut decisions = std::mem::take(&mut *self.lock());
        decisions.sort_by(|a, b| a.position.cmp(&b.position));
        decisions
    }
}

/// A request that is being decided: its metadata, and the log its decisions go to. It stands for
/// one step of the request, with the role that step has.
///
/// It gives access to the metadata wherever `&RequestMetadata` is expected.
#[derive(Clone, Debug)]
pub struct DecidingRequest<'a> {
    metadata: &'a RequestMetadata,
    /// `None` for a check whose answer goes into no record.
    log: Option<Arc<DecisionLog>>,
    step: Vec<u32>,
    role: DecisionRole,
    /// The object to name in place of the one a guard names, which a request can name in another
    /// way, such as by its location.
    named_as: Option<EntityDescriptor>,
    /// Whether the caller of the check lists its decisions itself, all but the inspections.
    logs_only_inspections: bool,
}

impl std::ops::Deref for DecidingRequest<'_> {
    type Target = RequestMetadata;

    fn deref(&self) -> &RequestMetadata {
        self.metadata
    }
}

impl<'a> DecidingRequest<'a> {
    pub(crate) fn logged(metadata: &'a RequestMetadata, log: Arc<DecisionLog>) -> Self {
        Self {
            metadata,
            log: Some(log),
            step: Vec::new(),
            role: DecisionRole::Requested,
            named_as: None,
            logs_only_inspections: false,
        }
    }

    /// For a check whose decisions reach no record from here: the caller lists them itself, or
    /// the check belongs to no request.
    #[must_use]
    pub fn unrecorded(metadata: &'a RequestMetadata) -> Self {
        Self {
            metadata,
            log: None,
            step: Vec::new(),
            role: DecisionRole::Requested,
            named_as: None,
            logs_only_inspections: false,
        }
    }

    #[must_use]
    pub fn metadata(&self) -> &'a RequestMetadata {
        self.metadata
    }

    /// This step, for a spawned task, which holds the metadata itself.
    pub(crate) fn for_task(
        &self,
    ) -> impl for<'b> Fn(&'b RequestMetadata) -> DecidingRequest<'b> + Send + use<> {
        let Self {
            metadata: _,
            log,
            step,
            role,
            named_as,
            logs_only_inspections,
        } = self.clone();
        move |metadata| DecidingRequest {
            metadata,
            log: log.clone(),
            step: step.clone(),
            role,
            named_as: named_as.clone(),
            logs_only_inspections,
        }
    }

    fn with_role(&self, role: DecisionRole) -> Self {
        Self {
            role: self.role.max(role),
            ..self.clone()
        }
    }

    /// A step the request needs for its own action.
    #[must_use]
    pub fn required(&self) -> Self {
        self.with_role(DecisionRole::Required)
    }

    /// A needed step that thousands of requests in a row repeat with the same answer.
    #[must_use]
    pub fn routine(&self) -> Self {
        self.with_role(DecisionRole::Routine)
    }

    /// A step that only shapes the answer.
    #[must_use]
    pub fn extra(&self) -> Self {
        self.with_role(DecisionRole::Extra)
    }

    /// The step that decides which objects a listing shows.
    #[must_use]
    pub fn listed(&self) -> Self {
        self.with_role(DecisionRole::Listed)
    }

    /// A step that logs only whether the caller may inspect another principal's permissions. The
    /// caller of the check lists its other decisions itself.
    #[must_use]
    pub(crate) fn only_inspections(&self) -> Self {
        Self {
            logs_only_inspections: true,
            ..self.clone()
        }
    }

    /// The same step, which names its object as `entity`.
    #[must_use]
    pub fn on_object_named(&self, entity: EntityDescriptor) -> Self {
        Self {
            named_as: Some(entity),
            ..self.clone()
        }
    }

    /// The same step, which names its object as `entity` unless it already has a name for it.
    #[must_use]
    pub(super) fn on_object_named_unless_set(&self, entity: EntityDescriptor) -> Self {
        if self.named_as.is_some() {
            self.clone()
        } else {
            self.on_object_named(entity)
        }
    }

    /// A step of its own, whose answers a guard can take back as without effect.
    #[must_use]
    pub fn step(&self) -> Self {
        let mut step = self.clone();
        if let Some(log) = &self.log {
            step.step.push(log.next());
        }
        step
    }

    /// Steps that run at the same time, in request order.
    #[must_use]
    pub fn steps<const N: usize>(&self) -> [Self; N] {
        std::array::from_fn(|_| self.step())
    }

    /// This step, as the one that decides which rows of a page a listing shows.
    pub(crate) fn listed_page(&self) -> ListedPage {
        ListedPage {
            log: self.log.clone(),
            step: self.step.clone(),
        }
    }

    /// The question `asked` on `entity`, as the log names it. `None` if nothing is logged.
    pub(super) fn question<A>(
        &self,
        asked: &AskedAction<A>,
        entity: impl FnOnce() -> EntityDescriptor,
    ) -> Option<Question> {
        self.log.as_ref()?;
        Some(Question {
            step: self.step.clone(),
            role: self.role.max(asked.role),
            action: asked.recorded_as.clone(),
            entity: self.named_as.clone().unwrap_or_else(entity),
            is_logged: !self.logs_only_inspections,
        })
    }

    /// The question whether the caller may inspect another principal's permissions on the object
    /// of `asked`, a question about that principal. It has the role of this step: it decides on
    /// the request, also where the answer to `asked` only shapes the answer. In a step that logs
    /// only inspections, it is asked on each object of the request.
    pub(super) fn inspection(&self, asked: Option<&Question>) -> Option<Question> {
        let role = if self.logs_only_inspections {
            self.role.max(DecisionRole::PerObject)
        } else {
            self.role
        };
        Some(Question {
            role,
            action: ManagementAction::IntrospectPermissions.descriptor(),
            is_logged: true,
            ..asked?.clone()
        })
    }

    /// Logs the answer to each of `questions`, decided for `principal`, or for the caller if
    /// `None`. An authorizer that failed gives none.
    pub(super) fn answered(
        &self,
        questions: Vec<Option<Question>>,
        principal: Option<&UserOrRoleId>,
        decisions: Option<&[AuthorizationDecision]>,
    ) {
        let Some(log) = &self.log else { return };
        let logged: Vec<LoggedDecision> = questions
            .into_iter()
            .enumerate()
            .filter_map(|(index, question)| {
                let decision = decisions
                    .and_then(|decisions| decisions.get(index))
                    .cloned();
                let question = question.filter(|question| question.is_logged)?;
                Some(question.with_answer(log.next(), principal.cloned(), decision))
            })
            .collect();
        log.lock().extend(logged);
    }

    /// Logs that a rule of Lakekeeper refuses `asked` on `entity`, such as a missing object.
    pub(super) fn refused_by_rule<A>(&self, asked: &[AskedAction<A>], entity: &EntityDescriptor) {
        let questions: Vec<Option<Question>> = asked
            .iter()
            .map(|asked| self.question(asked, || entity.clone()))
            .collect();
        let refused = vec![AuthorizationDecision::deny(); questions.len()];
        self.answered(questions, None, Some(&refused));
    }

    /// Logs `decision`, which the code itself put together, such as one check of a batch.
    pub fn log(&self, decision: Authorization) {
        let role = match decision.purpose {
            AuthorizationPurpose::Requested => DecisionRole::Requested,
            AuthorizationPurpose::Required => DecisionRole::Required,
            AuthorizationPurpose::Response => DecisionRole::Extra,
        };
        let Some(log) = &self.log else { return };
        let mut position = self.step.clone();
        position.push(log.next());
        log.lock().push(LoggedDecision {
            position: Position(position),
            role: self.role.max(role),
            had_effect: true,
            decision,
        });
    }

    /// States that no answer of this step had an effect on the request.
    pub(crate) fn had_no_effect(&self) {
        self.had_no_effect_where(|_| true);
    }

    /// States that the answers of this step that `is_unused` picks had no effect.
    pub(crate) fn had_no_effect_where(&self, is_unused: impl Fn(&Authorization) -> bool) {
        self.update(|logged| {
            if is_unused(&logged.decision) {
                logged.had_effect = false;
            }
        });
    }

    /// States that the answers of this step that only shape the answer of the request had no
    /// effect, because the request is refused.
    pub(super) fn extras_had_no_effect(&self) {
        self.update(|logged| {
            if logged.role >= DecisionRole::Extra {
                logged.had_effect = false;
            }
        });
    }

    /// States that `action`, which the request also needed, gets the same answer in thousands of
    /// requests in a row.
    #[cfg(feature = "s3-signer")]
    pub(crate) fn is_routine(&self, action: &impl EventAction) {
        let action = action.action_descriptor();
        self.update(|logged| {
            if logged.role == DecisionRole::Required && logged.decision.action == action {
                logged.role = DecisionRole::Routine;
            }
        });
    }

    /// States that the request turned out to need the extra `action`, whose "no" refuses it.
    pub(crate) fn refused_by_extra(&self, action: &impl EventAction) {
        let action = action.action_descriptor();
        self.update(|logged| {
            if logged.decision.action == action && logged.decision.allowed == Some(false) {
                logged.role = logged.role.min(DecisionRole::Required);
            }
        });
    }

    fn update(&self, change: impl Fn(&mut LoggedDecision)) {
        let Some(log) = &self.log else { return };
        for logged in &mut *log.lock() {
            if logged.position.is_in(&self.step) {
                change(logged);
            }
        }
    }
}

/// A step of a request that decided which rows of one page a listing shows.
#[derive(Clone, Debug, Default)]
pub(crate) struct ListedPage {
    /// `None` if nothing is logged.
    log: Option<Arc<DecisionLog>>,
    step: Vec<u32>,
}

impl ListedPage {
    /// States that the listing ended before it reached the objects with `ids`, so that the
    /// answers on them had no effect.
    pub(crate) fn did_not_reach(&self, ids: &HashSet<String>) {
        let Some(log) = &self.log else { return };
        if ids.is_empty() {
            return;
        }
        for logged in &mut *log.lock() {
            let mut fields = logged.decision.entity.fields.iter();
            if logged.position.is_in(&self.step) && fields.any(|field| ids.contains(&field.value)) {
                logged.had_effect = false;
            }
        }
    }
}

/// A question to the authorizer, as the log names it.
#[derive(Clone, Debug)]
pub(super) struct Question {
    step: Vec<u32>,
    role: DecisionRole,
    action: ActionDescriptor,
    entity: EntityDescriptor,
    /// False if the caller of the check lists the decision itself.
    is_logged: bool,
}

impl Question {
    fn with_answer(
        self,
        number: u32,
        for_principal: Option<UserOrRoleId>,
        decision: Option<AuthorizationDecision>,
    ) -> LoggedDecision {
        let Self {
            step: mut position,
            role,
            action,
            entity,
            is_logged: _,
        } = self;
        position.push(number);
        let mut decision = entry(role.purpose(), action, entity, decision);
        decision.for_principal = for_principal;
        LoggedDecision {
            position: Position(position),
            role,
            had_effect: true,
            decision,
        }
    }
}

/// The entry of one question. `decision` is `None` if it was not answered.
pub(crate) fn entry(
    purpose: AuthorizationPurpose,
    action: ActionDescriptor,
    entity: EntityDescriptor,
    decision: Option<AuthorizationDecision>,
) -> Authorization {
    let allowed = decision.as_ref().map(|decision| decision.allowed);
    let (determined_by, evaluation_errors) = decision
        .map(|decision| (decision.determined_by, decision.evaluation_errors))
        .unwrap_or_default();
    Authorization {
        id: None,
        purpose,
        for_principal: None,
        action,
        entity,
        allowed,
        determined_by,
        evaluation_errors,
        refused_grants: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use AuthorizationPurpose::{Requested, Required, Response};
    use CatalogTableAction::{GetMetadata, ReadData, ReadGrants, Rename, Undrop, WriteData};

    use super::*;
    use crate::service::{
        authz::{
            CatalogTableAction, DeterminingFactor, PolicyEffect, PolicyEvaluationError,
            PolicyEvaluationErrorKind,
            guard::{RequiredActions, behind_gate, both_allowed},
            hiding_rules::ObjectAccessOutcome,
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource,
            context::{EntityType, FIELD_NAME_TABLE_ID},
            record_assembler::{AssembledDecisions, assemble},
        },
    };

    fn yes(policy_id: &str) -> AuthorizationDecision {
        AuthorizationDecision::new(true, vec![policy(policy_id, PolicyEffect::Permit)])
    }

    fn no(policy_id: &str) -> AuthorizationDecision {
        AuthorizationDecision::new(false, vec![policy(policy_id, PolicyEffect::Forbid)])
    }

    fn policy(policy_id: &str, effect: PolicyEffect) -> DeterminingFactor {
        DeterminingFactor::Policy {
            policy_id: policy_id.to_string(),
            name: None,
            effect,
            source: None,
        }
    }

    /// `decision`, with a policy that failed in it.
    fn with_failure(mut decision: AuthorizationDecision) -> AuthorizationDecision {
        decision.evaluation_errors = vec![failed()];
        decision
    }

    fn failed() -> PolicyEvaluationError {
        PolicyEvaluationError {
            policy_id: "broken".to_string(),
            name: None,
            effect: PolicyEffect::Forbid,
            source: None,
            kind: PolicyEvaluationErrorKind::IntegerOverflow,
        }
    }

    /// Asks `action` on the table `id` in `deciding`, which `decision` answers.
    fn ask_on(
        deciding: &DecidingRequest<'_>,
        id: &str,
        action: impl Into<AskedAction<CatalogTableAction>>,
        decision: Option<AuthorizationDecision>,
    ) {
        let question = deciding.question(&action.into(), || object(id));
        let decisions = decision.map(|decision| vec![decision]);
        deciding.answered(vec![question], None, decisions.as_deref());
    }

    fn object(id: &str) -> EntityDescriptor {
        EntityDescriptor::new(EntityType::Table).field(FIELD_NAME_TABLE_ID, &id)
    }

    fn ask(
        deciding: &DecidingRequest<'_>,
        action: CatalogTableAction,
        decision: AuthorizationDecision,
    ) {
        ask_on(deciding, "t", action, Some(decision));
    }

    /// What the record shows of a request that `decide` decides.
    fn recorded(decide: impl FnOnce(&DecidingRequest<'_>)) -> AssembledDecisions {
        let metadata = RequestMetadata::new_unauthenticated();
        let log = Arc::new(DecisionLog::default());
        decide(&DecidingRequest::logged(&metadata, Arc::clone(&log)));
        assemble(log.take())
    }

    /// (purpose, action, answer, deciding policies)
    type Line = (AuthorizationPurpose, String, Option<bool>, Vec<String>);

    fn line(
        purpose: AuthorizationPurpose,
        action: &CatalogTableAction,
        allowed: Option<bool>,
        policies: &[&str],
    ) -> Line {
        let policies = policies.iter().map(ToString::to_string).collect();
        let action = action.action_descriptor().action_name.to_string();
        (purpose, action, allowed, policies)
    }

    fn lines(assembled: &AssembledDecisions) -> Vec<Line> {
        assembled
            .entries
            .iter()
            .map(|entry| {
                let policies = entry.determined_by.iter().map(|factor| match factor {
                    DeterminingFactor::Policy { policy_id, .. } => policy_id.clone(),
                    other => format!("{other:?}"),
                });
                (
                    entry.purpose,
                    entry.action.action_name.to_string(),
                    entry.allowed,
                    policies.collect(),
                )
            })
            .collect()
    }

    #[derive(Debug, PartialEq)]
    struct Refused(&'static str, AuthorizationFailureReason);

    impl AuthorizationFailureSource for Refused {
        fn to_failure_reason(&self) -> AuthorizationFailureReason {
            self.1.clone()
        }

        fn into_error_model(self) -> iceberg_ext::catalog::rest::ErrorModel {
            iceberg_ext::catalog::rest::ErrorModel::internal(self.0, "TestRefusal", None)
        }
    }

    /// Two guards asked at once: the answers of the one that did not refuse the request had no
    /// effect. Only the requested action, and one in which a policy failed, are listed anyway.
    #[test]
    fn an_answer_without_effect_is_listed_only_if_requested_or_failed() {
        use AuthorizationFailureReason::{ActionForbidden, CannotSeeResource};

        let undrop = || line(Requested, &Undrop, Some(true), &["undrop"]);
        let see = || line(Required, &GetMetadata, Some(true), &["see"]);
        let accept = || line(Required, &ReadData, Some(true), &["accept"]);
        let write = || line(Required, &WriteData, Some(true), &["write"]);
        let forbidden = |name| Err::<(), _>(Refused(name, ActionForbidden));
        let hidden = |name| Err::<(), _>(Refused(name, CannotSeeResource));

        let cases = [
            (
                Ok(()),
                Ok(()),
                None,
                vec![undrop(), see(), accept(), write()],
            ),
            (
                forbidden("first"),
                Ok(()),
                Some("first"),
                vec![undrop(), see(), write()],
            ),
            (
                Ok(()),
                forbidden("second"),
                Some("second"),
                vec![undrop(), see(), accept(), write()],
            ),
            (
                forbidden("first"),
                forbidden("second"),
                Some("first"),
                vec![undrop(), see(), write()],
            ),
            (
                forbidden("first"),
                hidden("second"),
                Some("second"),
                vec![undrop(), accept(), write()],
            ),
        ];
        for (first, second, answers, expected) in cases {
            let case = format!("{first:?}, {second:?}");
            let assembled = recorded(|deciding| {
                let steps = [deciding.step(), deciding.required().step()];
                ask(&steps[0], Undrop, yes("undrop"));
                ask(&steps[0].required(), GetMetadata, yes("see"));
                ask(&steps[1], ReadData, yes("accept"));
                ask(&steps[1], WriteData, with_failure(yes("write")));
                let result = both_allowed(&steps, first, second);
                assert_eq!(result.err().map(|refused| refused.0), answers, "{case}");
            });
            assert_eq!(lines(&assembled), expected, "{case}");
        }
    }

    #[test]
    fn a_refused_gate_leaves_only_the_requested_action_of_the_guard_behind_it() {
        let decide = |gate: Result<(), &'static str>, answer: AuthorizationDecision| {
            recorded(|deciding| {
                let [gate_step, step] = deciding.steps();
                ask(&step, Undrop, yes("undrop"));
                ask(&step.required(), GetMetadata, yes("see"));
                ask(&gate_step.required(), ReadData, answer);
                let _ = behind_gate(&step, gate, Ok(()));
            })
        };
        assert_eq!(
            lines(&decide(Ok(()), yes("use"))),
            [
                line(Requested, &Undrop, Some(true), &["undrop"]),
                line(Required, &ReadData, Some(true), &["use"]),
                line(Required, &GetMetadata, Some(true), &["see"]),
            ]
        );
        assert_eq!(
            lines(&decide(Err("hidden"), no("use"))),
            [
                line(Requested, &Undrop, Some(true), &["undrop"]),
                line(Required, &ReadData, Some(false), &["use"]),
            ]
        );
    }

    #[test]
    fn a_step_never_raises_the_role_of_a_question() {
        let assembled = recorded(|deciding| {
            ask(&deciding.required(), Rename, yes("a"));
            let write = AskedAction::from(WriteData).extra();
            ask_on(&deciding.required(), "t", write, Some(yes("b")));
            ask(&deciding.extra().required(), ReadData, yes("c"));
        });
        assert_eq!(
            lines(&assembled),
            [
                line(Required, &Rename, Some(true), &["a"]),
                line(Response, &WriteData, Some(true), &["b"]),
                line(Response, &ReadData, Some(true), &["c"]),
            ]
        );
    }

    #[test]
    fn a_question_asked_twice_is_listed_once() {
        let cases = [
            (yes("a"), Some(yes("a")), true, vec!["a"]),
            (yes("a"), Some(yes("b")), true, vec!["a", "b"]),
            (yes("a"), Some(no("b")), false, vec!["b"]),
            (no("a"), Some(yes("b")), false, vec!["a"]),
            (yes("a"), None, true, vec!["a"]),
        ];
        for (first, second, allowed, policies) in cases {
            let assembled = recorded(|deciding| {
                ask(deciding, GetMetadata, first);
                ask_on(&deciding.required(), "t", GetMetadata, second);
            });
            assert_eq!(
                lines(&assembled),
                [line(Requested, &GetMetadata, Some(allowed), &policies)]
            );
        }
    }

    #[test]
    fn a_policy_that_failed_in_either_answer_is_kept() {
        for answers in [
            [with_failure(yes("a")), no("b")],
            [no("b"), with_failure(yes("a"))],
        ] {
            let assembled = recorded(|deciding| {
                for answer in answers {
                    ask(deciding, GetMetadata, answer);
                }
            });
            assert_eq!(
                lines(&assembled),
                [line(Requested, &GetMetadata, Some(false), &["b"])]
            );
            assert_eq!(assembled.entries[0].evaluation_errors, [failed()]);
        }
    }

    /// Two actions with the same name on the same object are two questions if their context
    /// differs.
    #[test]
    fn the_context_of_an_action_is_part_of_the_question() {
        let assembled = recorded(|deciding| {
            for purge in [true, false] {
                let drop = CatalogTableAction::Drop {
                    force: false,
                    purge,
                };
                ask(deciding, drop, yes("a"));
            }
        });
        assert_eq!(assembled.entries.len(), 2);
    }

    /// A question the authorizer did not answer says something only about the requested action.
    #[test]
    fn only_the_requested_action_is_listed_without_an_answer() {
        let assembled = recorded(|deciding| {
            ask_on(&deciding.required(), "t", GetMetadata, None);
            ask_on(deciding, "t", Rename, None);
        });
        assert_eq!(lines(&assembled), [line(Requested, &Rename, None, &[])]);
    }

    #[test]
    fn an_extra_that_no_policy_allows_is_listed() {
        let assembled = recorded(|deciding| {
            ask(deciding, GetMetadata, yes("see"));
            ask(&deciding.extra(), WriteData, AuthorizationDecision::deny());
        });
        assert_eq!(
            lines(&assembled),
            [
                line(Requested, &GetMetadata, Some(true), &["see"]),
                line(Response, &WriteData, Some(false), &[]),
            ]
        );
    }

    #[test]
    fn a_routine_answer_is_listed_if_it_refuses_or_a_policy_failed() {
        let use_of_warehouse = |answer| {
            let assembled = recorded(|deciding| ask(&deciding.routine(), GetMetadata, answer));
            lines(&assembled)
        };
        assert_eq!(use_of_warehouse(yes("a")), []);
        assert_eq!(
            use_of_warehouse(no("a")),
            [line(Required, &GetMetadata, Some(false), &["a"])]
        );
        assert_eq!(
            use_of_warehouse(with_failure(yes("a"))),
            [line(Required, &GetMetadata, Some(true), &["a"])]
        );
    }

    /// A batch check asks on each object whether its caller may inspect another principal's
    /// permissions.
    #[test]
    fn an_equal_yes_on_each_object_is_listed_once_and_counted() {
        let assembled = recorded(|deciding| {
            let step = deciding.required().only_inspections();
            let per_object = |id: &str, answer| {
                let on_object = AskedAction::<CatalogTableAction>::from(GetMetadata);
                let asked = step.question(&on_object, || object(id));
                step.answered(vec![step.inspection(asked.as_ref())], None, Some(&[answer]));
            };
            per_object("first", yes("a"));
            per_object("equal", yes("a"));
            per_object("asked-again", yes("a"));
            per_object("asked-again", yes("a"));
            per_object("other-policy", yes("b"));
            per_object("failed", with_failure(yes("a")));
            per_object("refused", no("c"));
            per_object("refused-too", no("c"));
        });
        let listed: Vec<_> = assembled
            .entries
            .iter()
            .map(|entry| entry.entity.clone())
            .collect();
        assert_eq!(
            listed,
            ["first", "other-policy", "failed", "refused", "refused-too"].map(object)
        );
        assert_eq!(assembled.repeated_decisions, Some(2));
    }

    #[test]
    fn a_needed_answer_on_several_objects_is_not_counted_as_repeated() {
        let assembled = recorded(|deciding| {
            for id in ["a", "b"] {
                ask_on(&deciding.required(), id, GetMetadata, Some(yes("see")));
            }
        });
        assert_eq!(assembled.entries.len(), 2);
        assert_eq!(assembled.repeated_decisions, None);
    }

    /// The caller saw `shown`. The others were hidden, or on the rows after the page.
    #[test]
    fn a_listing_lists_what_it_shows_and_counts_what_it_hides() {
        let assembled = recorded(|deciding| {
            let page = deciding.listed().step();
            for (id, answer) in [
                ("shown", yes("a")),
                ("hidden", no("b")),
                ("hidden-by-failure", with_failure(no("c"))),
                ("after-the-page", yes("d")),
                ("hidden-after-the-page", no("e")),
            ] {
                ask_on(&page, id, GetMetadata, Some(answer));
            }
            let not_reached = ["after-the-page", "hidden-after-the-page"];
            page.listed_page()
                .did_not_reach(&not_reached.map(ToString::to_string).into());
        });
        assert_eq!(assembled.hidden_objects, Some(2));
        assert_eq!(
            lines(&assembled),
            [
                line(Response, &GetMetadata, Some(true), &["a"]),
                line(Response, &GetMetadata, Some(false), &["c"]),
            ]
        );
        assert_eq!(recorded(|_| ()).hidden_objects, None);
    }

    /// The entries follow the request, however its steps ended.
    #[test]
    fn steps_that_end_out_of_order_are_listed_in_request_order() {
        let assembled = recorded(|deciding| {
            let [first, second] = deciding.required().steps();
            ask(&second, WriteData, yes("b"));
            ask(&first, ReadData, yes("a"));
        });
        assert_eq!(
            lines(&assembled),
            [
                line(Required, &ReadData, Some(true), &["a"]),
                line(Required, &WriteData, Some(true), &["b"]),
            ]
        );
    }

    #[test]
    fn an_extra_that_refuses_the_request_is_required() {
        let assembled = recorded(|deciding| {
            ask(&deciding.extra(), GetMetadata, no("a"));
            ask(&deciding.extra(), WriteData, no("b"));
            deciding.refused_by_extra(&GetMetadata);
        });
        assert_eq!(
            lines(&assembled),
            [
                line(Required, &GetMetadata, Some(false), &["a"]),
                line(Response, &WriteData, Some(false), &["b"]),
            ]
        );
    }

    /// An authorizer's own name for "can see" survives, whether or not it is what is required.
    #[test]
    fn a_required_visibility_check_keeps_the_name_it_was_given() {
        let named = AskedAction::named(GetMetadata, ReadData.action_descriptor());
        let guard = RequiredActions::<CatalogTableAction>::new(GetMetadata.into(), &[named]);
        let logged_actions: Vec<_> = guard
            .asked()
            .iter()
            .map(|asked| asked.recorded_as().action_name.to_string())
            .collect();
        assert_eq!(logged_actions, ["read_data"]);
    }

    #[test]
    fn can_see_is_asked_first_and_once() {
        let asked = |required: &[CatalogTableAction]| {
            let required: Vec<_> = required.iter().cloned().map(AskedAction::from).collect();
            RequiredActions::<CatalogTableAction>::new(GetMetadata.into(), &required)
                .asked()
                .iter()
                .map(|asked| asked.action.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            asked(&[Rename, GetMetadata, Undrop]),
            [GetMetadata, Rename, Undrop]
        );
        assert_eq!(asked(&[]), [GetMetadata]);
    }

    /// Reading the grants of an object makes it visible: the refused "can see" had no effect.
    #[test]
    fn a_refused_visibility_that_a_grant_read_stands_in_for_is_left_out() {
        let decide = |read_grants: AuthorizationDecision| {
            recorded(|deciding| {
                let step = deciding.step();
                let guard = RequiredActions::<CatalogTableAction>::new(
                    GetMetadata.into(),
                    &[ReadGrants.into()],
                );
                let decisions = [AuthorizationDecision::deny(), read_grants];
                for (asked, decision) in guard.asked().iter().zip(&decisions) {
                    ask_on(&step, "t", asked.clone(), Some(decision.clone()));
                }
                let is_allowed = decisions[1].allowed;
                let outcome = guard.conclude(&step, &decisions);
                assert_eq!(matches!(outcome, ObjectAccessOutcome::Allowed), is_allowed);
            })
        };
        assert_eq!(
            lines(&decide(yes("a"))),
            [line(Requested, &ReadGrants, Some(true), &["a"])]
        );
        assert_eq!(
            lines(&decide(no("a"))),
            [
                line(Requested, &ReadGrants, Some(false), &["a"]),
                line(Required, &GetMetadata, Some(false), &[]),
            ]
        );
    }

    /// A second record repeats what the first lists, as decisions the request needed.
    #[test]
    fn repeated_decisions_are_required_ones() {
        let metadata = RequestMetadata::new_unauthenticated();
        let [first, second] = [(); 2].map(|()| Arc::new(DecisionLog::default()));
        ask(
            &DecidingRequest::logged(&metadata, Arc::clone(&first)),
            GetMetadata,
            yes("a"),
        );
        second.repeat_as_required(&first);
        ask(
            &DecidingRequest::logged(&metadata, Arc::clone(&second)),
            ReadData,
            yes("b"),
        );
        assert_eq!(
            lines(&assemble(first.take())),
            [line(Requested, &GetMetadata, Some(true), &["a"])]
        );
        assert_eq!(
            lines(&assemble(second.take())),
            [
                line(Requested, &ReadData, Some(true), &["b"]),
                line(Required, &GetMetadata, Some(true), &["a"]),
            ]
        );
    }
}
