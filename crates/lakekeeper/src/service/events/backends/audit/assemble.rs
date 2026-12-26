//! Event payload in, shape out. The only place a wire field gets its value.

use std::{collections::BTreeMap, sync::Arc};

use super::{
    Decision,
    enrichment::Enrichment,
    parts::{
        ActionRecord, ActorRecord, DecisionRecord, Emitters, EntityFields, EntityRecord,
        ErrorRecord, EventId, HandlerContext, RecordTime, RoleSubjectRecord, SubjectRecord,
        UserSubjectRecord, include_role_source_id,
    },
    shapes::{AuthorizationRecord, ReplayRecord},
    snapshots::IdentitySnapshotRecord,
};
use crate::{
    audit::EmitterStamp,
    request_metadata::{RequestMetadata, UserAgent},
    service::{
        RoleId, UserId,
        authz::{ActionDescriptor, UserOrRoleId},
        events::{
            Authorization, AuthorizationError, AuthorizationFailedEvent,
            AuthorizationFailureReason, AuthorizationSucceededEvent, IdempotentReplayEvent,
            context::{
                ActionContextKey, ContextEntry, EntityDescriptor, EntityType, EventEntities,
            },
        },
        idempotency::IdempotencyKey,
    },
};

pub(crate) fn authorization_succeeded<'a>(
    event: &'a AuthorizationSucceededEvent,
    enrichment: &Enrichment<'_>,
) -> AuthorizationRecord<'a> {
    authorization(
        AuthorizationInput::builder()
            .request_metadata(&event.request_metadata)
            .occurred_at(event.occurred_at)
            .actions(&event.actions)
            .entities(&event.entities)
            .identities(&event.identities)
            .extra_context(&event.extra_context)
            .authorizations(&event.authorizations)
            .decision(Decision::Allowed)
            .build(),
        enrichment,
    )
}

pub(crate) fn authorization_failed<'a>(
    event: &'a AuthorizationFailedEvent,
    enrichment: &Enrichment<'_>,
) -> AuthorizationRecord<'a> {
    authorization(
        AuthorizationInput::builder()
            .request_metadata(&event.request_metadata)
            .occurred_at(event.occurred_at)
            .actions(&event.actions)
            .entities(&event.entities)
            .identities(&[])
            .extra_context(&event.extra_context)
            .authorizations(&event.authorizations)
            .decision(Decision::Denied)
            .failure(Some((
                &event.failure_reason,
                event.failure_entity_type,
                &event.error,
            )))
            .build(),
        enrichment,
    )
}

#[derive(Clone, Copy, typed_builder::TypedBuilder)]
struct AuthorizationInput<'a> {
    request_metadata: &'a RequestMetadata,
    occurred_at: chrono::DateTime<chrono::Utc>,
    actions: &'a [ActionDescriptor],
    entities: &'a EventEntities,
    identities: &'a [IdentitySnapshotRecord<'static>],
    extra_context: &'a BTreeMap<&'static str, ContextEntry>,
    authorizations: &'a [Authorization],
    decision: Decision,
    #[builder(default)]
    failure: Option<(
        &'a AuthorizationFailureReason,
        Option<EntityType>,
        &'a AuthorizationError,
    )>,
}

fn authorization<'a>(
    input: AuthorizationInput<'a>,
    enrichment: &Enrichment<'_>,
) -> AuthorizationRecord<'a> {
    let AuthorizationInput {
        request_metadata,
        occurred_at,
        actions,
        entities,
        identities,
        extra_context,
        authorizations,
        decision,
        failure,
    } = input;
    let time = RecordTime::from(occurred_at);
    AuthorizationRecord {
        emitters: Emitters::of(
            EmitterStamp::of::<crate::Lakekeeper>(),
            contributors(actions, authorizations, extra_context),
        ),
        actions: self::actions(actions, enrichment),
        entities: self::entities(entities),
        identities: identity_records(identities, enrichment),
        request_id: request_metadata.request_id().clone(),
        event_id: EventId::at(time),
        time,
        actor: actor(request_metadata, enrichment),
        privilege_source: request_metadata.privilege_source().as_wire(),
        user_agent: user_agent(request_metadata),
        break_glass: request_metadata.break_glass_reason(),
        context: handler_context(extra_context),
        authorizations: decisions(authorizations, enrichment),
        idempotency_key: idempotency_key(request_metadata),
        decision: decision.as_wire(),
        failure_reason: failure.map(|(reason, _, _)| reason.as_wire()),
        failure_entity_type: failure
            .and_then(|(_, entity_type, _)| entity_type)
            .map(|entity_type| entity_type.as_wire()),
        error: failure.map(|(_, _, error)| ErrorRecord::from(error)),
    }
}

pub(crate) fn replay<'a>(
    event: &'a IdempotentReplayEvent,
    enrichment: &Enrichment<'_>,
) -> ReplayRecord<'a> {
    let time = RecordTime::from(event.occurred_at);
    ReplayRecord {
        emitters: Emitters::of(
            EmitterStamp::of::<crate::Lakekeeper>(),
            contributors(&event.actions, &[], &BTreeMap::new()),
        ),
        actions: actions(&event.actions, enrichment),
        entities: entities(&event.entities),
        request_id: event.request_metadata.request_id().clone(),
        event_id: EventId::at(time),
        time,
        actor: actor(&event.request_metadata, enrichment),
        privilege_source: event.request_metadata.privilege_source().as_wire(),
        user_agent: user_agent(&event.request_metadata),
        idempotency_key: event.idempotency_key.as_uuid(),
    }
}

/// The request's actor, with its email and display name from the token or, failing that,
/// from `enrichment`.
pub(crate) fn actor(
    request_metadata: &RequestMetadata,
    enrichment: &Enrichment<'_>,
) -> ActorRecord {
    let mut actor = ActorRecord::from_request(request_metadata);
    if let Some(user_id) = request_metadata.user_id() {
        if actor.lacks_email() {
            actor = actor.with_email(enrichment.email(user_id).cloned());
        }
        if actor.lacks_display_name() {
            actor = actor.with_display_name(enrichment.display_name(user_id).cloned());
        }
    }
    if let Some(assumed_role) = actor.assumed_role.as_mut()
        && assumed_role.display_name.is_none()
    {
        assumed_role.display_name = enrichment.role_display_name(&assumed_role.role_id).cloned();
    }
    actor
}

/// A principal named as a target, with what `enrichment` knows about it.
pub(crate) fn subject<'a>(id: &'a UserOrRoleId, enrichment: &Enrichment<'_>) -> SubjectRecord<'a> {
    enriched_subject(SubjectRecord::of(id), enrichment)
}

/// `subject` with what `enrichment` knows about it: a user's email and display name, a
/// role's provider, source and display name. Fields the subject already carries are kept.
pub(crate) fn enriched_subject<'a>(
    mut record: SubjectRecord<'a>,
    enrichment: &Enrichment<'_>,
) -> SubjectRecord<'a> {
    match &mut record {
        SubjectRecord::User(user) => enrich_user_subject(user, enrichment),
        SubjectRecord::Role(role) => enrich_role_subject(role, enrichment),
    }
    record
}

/// Fill missing user metadata from the id and `enrichment`, keeping what `user` already carries.
fn enrich_user_subject(user: &mut UserSubjectRecord<'_>, enrichment: &Enrichment<'_>) {
    if user.provider_id.is_none() {
        user.provider_id = user.user.idp_id().map(Arc::from);
    }
    if user.subject.is_none() {
        user.subject = Some(Arc::from(user.user.subject_in_idp()));
    }
    if user.email.is_none() {
        user.email = enrichment.email(&user.user).cloned();
    }
    if user.display_name.is_none() {
        user.display_name = enrichment.display_name(&user.user).cloned();
    }
}

/// Fill missing role metadata from `enrichment`, keeping what `role` already carries.
fn enrich_role_subject(role: &mut RoleSubjectRecord, enrichment: &Enrichment<'_>) {
    if let Some(ident) = enrichment.role(&role.role) {
        if role.provider_id.is_none() {
            role.provider_id = Some(Arc::clone(ident));
        }
        if role.source_id.is_none() {
            role.source_id = include_role_source_id().then(|| Arc::clone(ident));
        }
    }
    if role.display_name.is_none() {
        role.display_name = enrichment.role_display_name(&role.role).cloned();
    }
}

/// Whether the actions or authorizations name grant or role-membership actions, for which
/// the actor's assumed role is looked up so its display name appears on the record.
pub(crate) fn names_assumed_role(
    actions: &[ActionDescriptor],
    authorizations: &[Authorization],
) -> bool {
    actions
        .iter()
        .chain(
            authorizations
                .iter()
                .map(|authorization| &authorization.action),
        )
        .map(|descriptor| descriptor.action_name.text())
        .any(|name| {
            matches!(
                name,
                "apply_grants" | "revoke_subtree_grants" | "manage_role_assignments"
            ) || (name.starts_with("update_") && name.ends_with("_assignments"))
        })
}

/// Every emitter other than Lakekeeper whose vocabulary this record carries a name from.
///
/// Action names and `context` keys may come from crates Lakekeeper does not know; each carries
/// the emitter that declared it.
fn contributors<'a>(
    actions: &'a [ActionDescriptor],
    authorizations: &'a [Authorization],
    extra_context: &'a BTreeMap<&'static str, ContextEntry>,
) -> impl Iterator<Item = EmitterStamp> + 'a {
    let from_actions = actions
        .iter()
        .chain(authorizations.iter().map(|a| &a.action))
        .map(|descriptor| descriptor.action_name.emitter());
    let from_context = extra_context.values().map(|entry| entry.emitter);
    from_actions.chain(from_context)
}

/// The `User-Agent` header, verbatim and unverified, or `None` when the caller sent none.
fn user_agent(request_metadata: &RequestMetadata) -> Option<&str> {
    request_metadata.user_agent().map(UserAgent::as_str)
}

/// The request's `Idempotency-Key`, or `None` when the caller sent none.
fn idempotency_key(request_metadata: &RequestMetadata) -> Option<uuid::Uuid> {
    request_metadata
        .idempotency_key()
        .map(IdempotencyKey::as_uuid)
}

pub(crate) fn action(descriptor: &ActionDescriptor, enrichment: &Enrichment<'_>) -> ActionRecord {
    ActionRecord {
        action_name: descriptor.action_name,
        context: descriptor
            .context
            .iter()
            .map(|key| (key.as_str(), context_value(key, enrichment)))
            .collect(),
    }
}

/// The value of an action's context key, with an email on each user it names.
fn context_value(key: &ActionContextKey, enrichment: &Enrichment<'_>) -> serde_json::Value {
    match key {
        ActionContextKey::Principals(subjects) => serde_json::to_value(
            subjects
                .iter()
                .map(|subject| enriched_subject(subject.reborrow(), enrichment))
                .collect::<Vec<_>>(),
        )
        .expect("audit types serialize to JSON"),
        ActionContextKey::Principal(subject) => {
            serde_json::to_value(enriched_subject(subject.reborrow(), enrichment))
                .expect("audit types serialize to JSON")
        }
        _ => key.value(),
    }
}

fn actions(descriptors: &[ActionDescriptor], enrichment: &Enrichment<'_>) -> Vec<ActionRecord> {
    descriptors
        .iter()
        .map(|descriptor| action(descriptor, enrichment))
        .collect()
}

pub(crate) fn entity(descriptor: &EntityDescriptor) -> EntityRecord<'_> {
    EntityRecord {
        entity_type: descriptor.entity_type.as_wire(),
        fields: EntityFields(&descriptor.fields),
    }
}

fn entities(entities: &EventEntities) -> Vec<EntityRecord<'_>> {
    entities.entities.iter().map(entity).collect()
}

pub(crate) fn decision<'a>(
    authorization: &'a Authorization,
    enrichment: &Enrichment<'_>,
) -> DecisionRecord<'a> {
    DecisionRecord {
        id: authorization.id.as_deref(),
        for_principal: authorization
            .for_principal
            .as_ref()
            .map(|id| subject(id, enrichment)),
        action: action(&authorization.action, enrichment),
        entity: entity(&authorization.entity),
        allowed: authorization.allowed,
        determined_by: &authorization.determined_by,
    }
}

fn decisions<'a>(
    authorizations: &'a [Authorization],
    enrichment: &Enrichment<'_>,
) -> Vec<DecisionRecord<'a>> {
    authorizations
        .iter()
        .map(|authorization| decision(authorization, enrichment))
        .collect()
}

/// The principals a record names besides its actor, for [`Enrichment::resolve`].
#[derive(Debug, Default)]
pub(crate) struct NamedPrincipals<'a> {
    pub(crate) users: Vec<&'a UserId>,
    pub(crate) roles: Vec<RoleId>,
}

impl<'a> NamedPrincipals<'a> {
    fn add(&mut self, principal: &'a UserOrRoleId) {
        match principal {
            UserOrRoleId::User(user_id) => self.users.push(user_id),
            UserOrRoleId::Role(role_id) => self.roles.push(*role_id),
        }
    }

    fn add_record(&mut self, subject: &'a SubjectRecord<'_>) {
        match subject {
            SubjectRecord::User(user) => self.users.push(&user.user),
            SubjectRecord::Role(role) => self.roles.push(role.role),
        }
    }

    /// The principals of grants: their recipients.
    pub(crate) fn of_grants(principals: impl IntoIterator<Item = &'a UserOrRoleId>) -> Self {
        let mut named = Self::default();
        for principal in principals {
            named.add(principal);
        }
        named
    }

    /// Add the users and roles named by the handler's identity snapshots.
    pub(crate) fn push_identities(&mut self, identities: &'a [IdentitySnapshotRecord<'static>]) {
        for identity in identities {
            match identity {
                IdentitySnapshotRecord::User(user) => self.users.push(user.user.as_ref()),
                IdentitySnapshotRecord::Role(role) => self.roles.push(role.role),
                IdentitySnapshotRecord::Resource(_) => {}
            }
        }
    }

    /// The principals of a record's decisions and actions: the subjects of its decisions,
    /// and the principals in its actions' `principals` and `principal`.
    pub(crate) fn of(actions: &'a [ActionDescriptor], authorizations: &'a [Authorization]) -> Self {
        let mut named = Self::default();
        for subject in authorizations
            .iter()
            .filter_map(|authorization| authorization.for_principal.as_ref())
        {
            named.add(subject);
        }
        let in_actions = actions
            .iter()
            .chain(
                authorizations
                    .iter()
                    .map(|authorization| &authorization.action),
            )
            .flat_map(|descriptor| &descriptor.context)
            .flat_map(|key| match key {
                ActionContextKey::Principals(principals) => principals.as_slice(),
                ActionContextKey::Principal(principal) => std::slice::from_ref(principal),
                _ => &[],
            });
        for subject in in_actions {
            named.add_record(subject);
        }
        named
    }
}

/// The handler-supplied identity snapshots with what `enrichment` knows about their users and
/// roles, or `None` when the handler supplied none.
fn identity_records<'a>(
    identities: &'a [IdentitySnapshotRecord<'static>],
    enrichment: &Enrichment<'_>,
) -> Option<Vec<IdentitySnapshotRecord<'a>>> {
    if identities.is_empty() {
        return None;
    }
    Some(
        identities
            .iter()
            .map(|identity| enriched_identity(identity, enrichment))
            .collect(),
    )
}

/// `identity`, borrowing its user id and with what `enrichment` knows about its user or role.
/// Handler-supplied fields are kept.
fn enriched_identity<'a>(
    identity: &'a IdentitySnapshotRecord<'static>,
    enrichment: &Enrichment<'_>,
) -> IdentitySnapshotRecord<'a> {
    match identity.reborrow() {
        IdentitySnapshotRecord::Resource(resource) => IdentitySnapshotRecord::Resource(resource),
        IdentitySnapshotRecord::Role(mut role) => {
            enrich_role_subject(&mut role, enrichment);
            IdentitySnapshotRecord::Role(role)
        }
        IdentitySnapshotRecord::User(mut user) => {
            enrich_user_subject(&mut user, enrichment);
            IdentitySnapshotRecord::User(user)
        }
    }
}

/// The handler-recorded `context`, or `None` when the handler recorded nothing, so the key is
/// omitted, not written as an empty object.
fn handler_context<'a>(
    extra_context: &'a BTreeMap<&'static str, ContextEntry>,
) -> Option<HandlerContext<'a>> {
    if extra_context.is_empty() {
        None
    } else {
        Some(HandlerContext(
            extra_context
                .iter()
                .map(|(key, entry)| (*key, &entry.value))
                .collect(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::{
        Actor, CatalogBackendError, Role, RoleId, RoleIdent,
        authz::EventAction as _,
        events::{
            EventCatalog, RoleIdentity,
            backends::audit::{
                parts::{RoleSubjectRecord, UserSubjectRecord},
                snapshots::ResourceSnapshotRecord,
            },
        },
    };

    #[derive(Debug)]
    struct RoleCatalog {
        role: RoleId,
        identity: RoleIdentity,
    }

    #[async_trait::async_trait]
    impl EventCatalog for RoleCatalog {
        async fn role_identities(
            &self,
            role_ids: &[RoleId],
        ) -> Result<std::collections::HashMap<RoleId, RoleIdentity>, CatalogBackendError> {
            Ok(role_ids
                .iter()
                .filter(|id| **id == self.role)
                .map(|id| (*id, self.identity.clone()))
                .collect())
        }
    }

    fn test_role(name: &str) -> Role {
        let mut role = Role::new_random_with_id(RoleId::new_random());
        role.name = name.to_string();
        role.ident = Arc::new(RoleIdent::new_unchecked("okta", "group-1"));
        role
    }

    #[test]
    fn actor_splits_principal_id_into_provider_and_subject() {
        let actor =
            ActorRecord::from_actor(&Actor::Principal(UserId::new_unchecked("oidc", "alice")));
        assert_eq!(actor.provider_id.as_deref(), Some("oidc"));
        assert_eq!(actor.subject.as_deref(), Some("alice"));
    }

    #[test]
    fn role_subject_from_role_carries_name_provider_and_source() {
        let role = test_role("analyst");
        let rec = RoleSubjectRecord::from_role(&role);
        assert_eq!(rec.display_name.as_deref(), Some("analyst"));
        assert!(rec.provider_id.is_some() && rec.source_id.is_some());
    }

    #[test]
    fn only_grant_and_membership_actions_look_up_the_assumed_role() {
        fn action_named(name: &'static str) -> ActionDescriptor {
            ActionDescriptor::builder()
                .action_name(crate::audit::AnyWireStr::from(crate::audit::Wire::<
                    crate::service::events::context::ManagementAction,
                >::new(name)))
                .build()
        }

        assert!(names_assumed_role(&[action_named("apply_grants")], &[]));
        assert!(names_assumed_role(
            &[action_named("update_warehouse_assignments")],
            &[]
        ));
        assert!(names_assumed_role(
            &[action_named("manage_role_assignments")],
            &[]
        ));
        assert!(!names_assumed_role(
            &[crate::service::authz::CatalogTableAction::ReadData.action_descriptor()],
            &[]
        ));
    }

    #[test]
    fn named_principals_collect_users_and_roles_from_identities() {
        let user = UserId::new_unchecked("oidc", "alice");
        let role = RoleId::new_random();
        let identities = vec![
            IdentitySnapshotRecord::Resource(ResourceSnapshotRecord::server()),
            IdentitySnapshotRecord::Role(RoleSubjectRecord::from_id(role)),
            IdentitySnapshotRecord::User(UserSubjectRecord::from_user_id(&user)),
        ];

        let mut named = NamedPrincipals::of(&[], &[]);
        named.push_identities(&identities);

        assert_eq!(named.users, vec![&user]);
        assert_eq!(named.roles, vec![role]);
    }

    #[tokio::test]
    async fn subject_and_identity_enrichment_keep_supplied_role_metadata_and_fill_missing() {
        let stored = test_role("analyst");
        let role_id = stored.id;
        let catalog_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-2"));
        let catalog_display: Arc<str> = Arc::from("catalog-analyst");
        let catalog = RoleCatalog {
            role: role_id,
            identity: RoleIdentity {
                ident: Arc::clone(&catalog_ident),
                display_name: Some(Arc::clone(&catalog_display)),
            },
        };
        let caller = RequestMetadata::test_user(UserId::new_unchecked("oidc", "alice"));
        let enrichment = Enrichment::resolve(
            Some(&catalog),
            &caller,
            std::iter::empty(),
            std::iter::once(&role_id),
        )
        .await;

        let supplied = RoleSubjectRecord::from_role(&stored);
        assert_eq!(
            enriched_subject(SubjectRecord::Role(supplied.clone()), &enrichment),
            SubjectRecord::Role(supplied.clone())
        );
        assert_eq!(
            enriched_identity(&IdentitySnapshotRecord::Role(supplied.clone()), &enrichment),
            IdentitySnapshotRecord::Role(supplied)
        );

        let expected = RoleSubjectRecord {
            role: role_id,
            provider_id: Some(Arc::clone(&catalog_ident)),
            source_id: include_role_source_id().then(|| Arc::clone(&catalog_ident)),
            display_name: Some(Arc::clone(&catalog_display)),
        };
        let bare = RoleSubjectRecord::from_id(role_id);
        assert_eq!(
            enriched_subject(SubjectRecord::Role(bare.clone()), &enrichment),
            SubjectRecord::Role(expected.clone())
        );
        assert_eq!(
            enriched_identity(&IdentitySnapshotRecord::Role(bare), &enrichment),
            IdentitySnapshotRecord::Role(expected)
        );

        let user = UserId::new_unchecked("oidc", "alice");
        let supplied = UserSubjectRecord::from_user_id(&user);
        assert_eq!(
            enriched_subject(SubjectRecord::User(supplied.clone()), &enrichment),
            SubjectRecord::User(supplied.clone())
        );
        assert_eq!(
            enriched_identity(&IdentitySnapshotRecord::User(supplied.clone()), &enrichment),
            IdentitySnapshotRecord::User(supplied)
        );
    }
}
