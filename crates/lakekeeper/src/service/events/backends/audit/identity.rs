//! Helpers for building operation record origins and principal snapshots.
//!
//! Best-effort: a lookup that fails or times out leaves its fields absent and never fails or
//! blocks a request or a record. User emails and display names and role source ids are gated
//! as on every other audit record.

use std::collections::HashSet;

use super::{
    AuditOperation, AuditOutcome, AuditPart, OperationRecord, RecordOrigin, SubjectRecord, Wire,
    assemble,
    enrichment::Enrichment,
    parts::{ActorRecord, include_user_email},
};
use crate::{
    request_metadata::RequestMetadata,
    service::{
        RoleId, UserId,
        authz::UserOrRoleId,
        events::{EventCatalog, EventDispatcher},
    },
};

/// Who and which request an operation record belongs to: the request's id and its actor, with
/// the actor's email and display name from the token or, failing that, from `catalog`.
///
/// The assumed role's display name is looked up only when `with_assumed_role_name` is true,
/// for grant and role-membership records.
pub async fn actor_origin(
    request: &RequestMetadata,
    catalog: Option<&dyn EventCatalog>,
    with_assumed_role_name: bool,
) -> RecordOrigin {
    let actor = ActorRecord::from_request(request);
    let wants_profile = include_user_email() && (actor.lacks_email() || actor.lacks_display_name());
    let assumed_role = actor.assumed_role.as_ref().map(|role| role.role_id);
    let wants_role = with_assumed_role_name && assumed_role.is_some();
    if catalog.is_some() && (wants_profile || wants_role) {
        let enrichment = Enrichment::resolve(
            catalog,
            request,
            request.user_id(),
            assumed_role.iter().filter(|_| with_assumed_role_name),
        )
        .await;
        let actor = assemble::actor(request, &enrichment);
        return RecordOrigin::of_request(request, actor);
    }
    RecordOrigin::of_request(request, actor)
}

/// Snapshots of `principals`, owning their ids: one subject per distinct principal in the order
/// first seen, each enriched best-effort from `catalog` and the request's token.
///
/// User emails and display names and role source ids are gated as on every other audit record.
pub async fn resolve_principals(
    catalog: Option<&dyn EventCatalog>,
    request: &RequestMetadata,
    principals: &[UserOrRoleId],
) -> Vec<SubjectRecord<'static>> {
    let mut seen = HashSet::new();
    let unique: Vec<&UserOrRoleId> = principals
        .iter()
        .filter(|id| seen.insert((*id).clone()))
        .collect();
    let users: Vec<&UserId> = unique
        .iter()
        .filter_map(|id| match id {
            UserOrRoleId::User(user) => Some(user),
            UserOrRoleId::Role(_) => None,
        })
        .collect();
    let role_ids: Vec<RoleId> = unique
        .iter()
        .filter_map(|id| match id {
            UserOrRoleId::Role(role) => Some(*role),
            UserOrRoleId::User(_) => None,
        })
        .collect();
    let enrichment =
        Enrichment::resolve(catalog, request, users.iter().copied(), role_ids.iter()).await;
    unique
        .into_iter()
        .map(|id| assemble::enriched_subject(SubjectRecord::from_user_or_role(id), &enrichment))
        .collect()
}

/// Dispatch one completed-operation record of `operation` with `context`, off the caller's
/// path. Does nothing while the audit trail is off.
pub fn emit_operation(
    events: &EventDispatcher,
    operation: Wire<AuditOperation>,
    origin: RecordOrigin,
    context: impl AuditPart<Emitter = crate::Lakekeeper> + Send + 'static,
    message: &'static str,
) {
    if !crate::audit::enabled() {
        return;
    }
    let target = events.clone();
    events.spawn_detached(async move {
        OperationRecord::<crate::Lakekeeper>::new(
            operation,
            origin,
            AuditOutcome::Success.as_wire(),
        )
        .context(context)
        .message(message)
        .dispatch(&target)
        .await;
    });
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex},
    };

    use super::*;
    use crate::{
        request_metadata::RequestMetadataTestBuilder,
        service::{
            ArcRoleIdent, CatalogBackendError, Role, RoleIdent, authn::Actor, authz::ResourceType,
            events::RoleIdentity, user_cache::UserProfile,
        },
    };

    /// A catalog recording which lookups an audit helper asks for.
    #[derive(Debug, Default)]
    struct RecordingCatalog {
        role: Option<RoleId>,
        calls: Mutex<Vec<String>>,
    }

    impl RecordingCatalog {
        fn calls(&self) -> Vec<String> {
            self.calls.lock().expect("call log poisoned").clone()
        }
    }

    #[async_trait::async_trait]
    impl EventCatalog for RecordingCatalog {
        async fn user_profiles<'a>(
            &self,
            _user_ids: &[&'a UserId],
        ) -> Result<HashMap<&'a UserId, UserProfile>, CatalogBackendError> {
            self.calls
                .lock()
                .expect("call log poisoned")
                .push("user_profiles".to_string());
            Ok(HashMap::new())
        }

        async fn role_identities(
            &self,
            role_ids: &[RoleId],
        ) -> Result<HashMap<RoleId, RoleIdentity>, CatalogBackendError> {
            self.calls
                .lock()
                .expect("call log poisoned")
                .push("role_identities".to_string());
            let ident: ArcRoleIdent = Arc::new(RoleIdent::new_unchecked("okta", "group-1"));
            Ok(role_ids
                .iter()
                .filter(|id| Some(**id) == self.role)
                .map(|id| {
                    (
                        *id,
                        RoleIdentity {
                            ident: Arc::clone(&ident),
                            display_name: Some(Arc::from("analysts")),
                        },
                    )
                })
                .collect())
        }
    }

    fn assumed_role_request(principal: &UserId, role_id: RoleId) -> RequestMetadata {
        let mut role = Role::new_random_with_id(role_id);
        role.ident = Arc::new(RoleIdent::new_unchecked("okta", "token-group"));
        RequestMetadataTestBuilder::builder()
            .actor(Actor::Role {
                principal: principal.clone(),
                assumed_role: Arc::new(role),
            })
            .principal_details(
                crate::service::authn::PrincipalDetails::builder()
                    .email("alice@example.com")
                    .name("Alice")
                    .build(),
            )
            .build()
    }

    #[tokio::test]
    async fn actor_origin_is_token_first_and_carries_assumed_role_name_only_when_asked() {
        let principal = UserId::new_unchecked("oidc", "alice");
        let role_id = RoleId::new_random();
        let request = assumed_role_request(&principal, role_id);
        let catalog = RecordingCatalog {
            role: Some(role_id),
            calls: Mutex::new(Vec::new()),
        };

        let origin = actor_origin(&request, Some(&catalog), false).await;
        let actor = origin.actor_record();
        assert_eq!(actor.principal.as_deref(), Some("oidc~alice"));
        assert_eq!(actor.provider_id.as_deref(), Some("oidc"));
        assert_eq!(actor.subject.as_deref(), Some("alice"));
        let assumed = actor.assumed_role.as_ref().expect("assumed role present");
        assert_eq!(assumed.role_id, role_id);
        assert_eq!(assumed.display_name, None);
        assert!(
            catalog.calls().is_empty(),
            "without the flag no lookup runs: {:?}",
            catalog.calls()
        );

        let origin = actor_origin(&request, Some(&catalog), true).await;
        let actor = origin.actor_record();
        let assumed = actor.assumed_role.as_ref().expect("assumed role present");
        assert_eq!(assumed.role_id, role_id);
        assert_eq!(assumed.display_name.as_deref(), Some("analysts"));
        assert_eq!(assumed.provider_id.source_id().as_str(), "token-group");
        assert_eq!(catalog.calls(), vec!["role_identities".to_string()]);
    }

    #[tokio::test]
    async fn resolve_principals_deduplicates_in_insertion_order() {
        let request = RequestMetadataTestBuilder::builder().build();
        let [a, b] = [
            UserId::new_unchecked("oidc", "a"),
            UserId::new_unchecked("oidc", "b"),
        ];
        let role = RoleId::new_random();
        let user = |id: &UserId| UserOrRoleId::User(id.clone());
        let got = resolve_principals(
            None,
            &request,
            &[user(&a), user(&b), user(&a), UserOrRoleId::Role(role)],
        )
        .await;
        assert_eq!(got.len(), 3);
        assert_eq!(serde_json::to_value(&got[0]).unwrap()["user"], "oidc~a");
        assert_eq!(
            serde_json::to_value(&got[2]).unwrap()["role"],
            role.to_string()
        );
    }

    /// Collects rendered log lines so a test can assert on the JSON a consumer receives.
    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedLogs {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("log buffer poisoned").extend(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl tracing_subscriber::fmt::MakeWriter<'_> for CapturedLogs {
        type Writer = Self;

        fn make_writer(&self) -> Self::Writer {
            self.clone()
        }
    }

    #[tokio::test]
    async fn emit_operation_writes_one_record_with_context_and_message() {
        use super::super::AuditEventListener;

        let logs = CapturedLogs::default();
        let subscriber = crate::audit::log_format(false)
            .with_writer(logs.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        let events = EventDispatcher::new(vec![Arc::new(AuditEventListener::new())]);
        let request = RequestMetadataTestBuilder::builder()
            .actor(Actor::Principal(UserId::new_unchecked("oidc", "alice")))
            .build();
        let origin = actor_origin(&request, None, false).await;
        let context = super::super::ResourceChangeContextRecord {
            resource: super::super::ResourceSnapshotRecord::new(ResourceType::Table)
                .with_resource_id("t1")
                .with_name("orders"),
            previous: None,
            requested: None,
        };

        emit_operation(
            &events,
            AuditOperation::TableCreated.as_wire(),
            origin,
            context,
            "Table created",
        );

        let mut records: Vec<serde_json::Value> = Vec::new();
        for _ in 0..100 {
            tokio::task::yield_now().await;
            let bytes = logs.0.lock().expect("log buffer poisoned").clone();
            let text = String::from_utf8(bytes).expect("log output must be utf-8");
            records = text
                .lines()
                .filter(|line| !line.trim().is_empty())
                .map(|line| serde_json::from_str(line).expect("log line must be valid json"))
                .collect();
            if !records.is_empty() {
                break;
            }
        }
        assert_eq!(records.len(), 1, "expected one audit record: {records:?}");
        let record = &records[0];
        assert_eq!(record["record_type"], "operation");
        assert_eq!(record["operation"], "table_created");
        assert_eq!(record["message"], "Table created");
        assert_eq!(record["context"]["resource"]["resource_type"], "table");
        assert_eq!(record["context"]["resource"]["resource_id"], "t1");
        assert!(record["context"].get("previous").is_none());
        assert!(record["context"].get("requested").is_none());
    }
}
