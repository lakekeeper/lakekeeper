//! Audit types and helpers for the OpenFGA assignments API.
//!
//! The assignment operation values and their context live beside the action vocabulary, under
//! Lakekeeper's emitter. Target snapshots are partial: built only from ids the endpoint
//! already holds, with no catalog read.

use std::{collections::HashMap, str::FromStr as _};

use lakekeeper::{
    ProjectId, WarehouseId,
    api::RequestMetadata,
    audit::{
        ActorRecord, AssignmentRelation, AuditOutcome, IdentitySnapshotRecord, OperationRecord,
        RecordOrigin, ResourceSnapshotRecord, RoleSubjectRecord, SubjectRecord, Wire,
        identity::{actor_origin, resolve_principals},
    },
    service::{
        CatalogStore, NamespaceId, Role, RoleId, TagDefinitionId, UserId,
        authz::{ResourceType, UserOrRoleId},
        events::{CatalogStoreReader, EventDispatcher},
    },
    tokio,
};

/// The `operation` values the OpenFGA assignments API emits.
#[lakekeeper::audit::audit_part(field = "operation")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AssignmentOperation {
    /// An assignment was written.
    AssignmentCreated,
    /// An assignment was removed.
    AssignmentDeleted,
}

/// Context of an assignment create or delete operation.
#[lakekeeper::audit::audit_part(context)]
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AssignmentChangeContextRecord<'a> {
    /// The resource whose assignments changed; a role snapshot for the role assignments endpoint.
    pub(crate) resource: IdentitySnapshotRecord<'a>,
    /// The principal the assignment names.
    pub(crate) principal: SubjectRecord<'a>,
    /// The relation written or deleted, from the registered relation vocabulary.
    pub(crate) relation: Wire<AssignmentRelation>,
}

/// The assignment relation `relation` names, as a wire value.
pub(crate) fn assignment_relation(relation: &str) -> Wire<AssignmentRelation> {
    AssignmentRelation::from_str(relation)
        .expect("an assignment relation is in AssignmentRelation")
        .as_wire()
}

/// The server as a target snapshot: its type is its whole identity.
pub(crate) fn server_target() -> IdentitySnapshotRecord<'static> {
    IdentitySnapshotRecord::Resource(ResourceSnapshotRecord::server())
}

/// A project as a partial target snapshot.
pub(crate) fn project_target(project_id: &ProjectId) -> IdentitySnapshotRecord<'static> {
    IdentitySnapshotRecord::Resource(
        ResourceSnapshotRecord::new(ResourceType::Project).with_resource_id(project_id.to_string()),
    )
}

/// A warehouse as a partial target snapshot: its id and containing warehouse id.
pub(crate) fn warehouse_target(warehouse_id: WarehouseId) -> IdentitySnapshotRecord<'static> {
    IdentitySnapshotRecord::Resource(
        ResourceSnapshotRecord::new(ResourceType::Warehouse)
            .with_resource_id(warehouse_id.to_string())
            .with_warehouse(warehouse_id),
    )
}

/// A namespace as a partial target snapshot: its id and namespace id, without its warehouse.
pub(crate) fn namespace_target(namespace_id: NamespaceId) -> IdentitySnapshotRecord<'static> {
    IdentitySnapshotRecord::Resource(
        ResourceSnapshotRecord::new(ResourceType::Namespace)
            .with_resource_id(namespace_id.to_string())
            .with_namespace_id(namespace_id),
    )
}

/// A table, view or generic table as a partial target snapshot: its id and warehouse id.
pub(crate) fn tabular_target(
    resource_type: ResourceType,
    id: &impl ToString,
    warehouse_id: WarehouseId,
) -> IdentitySnapshotRecord<'static> {
    IdentitySnapshotRecord::Resource(
        ResourceSnapshotRecord::new(resource_type)
            .with_resource_id(id.to_string())
            .with_warehouse(warehouse_id),
    )
}

/// A tag definition as a partial target snapshot: its id only.
pub(crate) fn tag_target(tag_definition_id: TagDefinitionId) -> IdentitySnapshotRecord<'static> {
    IdentitySnapshotRecord::Resource(
        ResourceSnapshotRecord::new(ResourceType::Tag)
            .with_resource_id(tag_definition_id.to_string()),
    )
}

/// A role as a target snapshot, carrying its loaded name, provider and gated source id.
pub(crate) fn role_target(role: &Role) -> IdentitySnapshotRecord<'static> {
    IdentitySnapshotRecord::Role(RoleSubjectRecord::from_role(role))
}

/// A role as an id-only target snapshot, for a role row that is missing.
pub(crate) fn role_id_target(role_id: RoleId) -> IdentitySnapshotRecord<'static> {
    IdentitySnapshotRecord::Role(RoleSubjectRecord::from_id(role_id))
}

/// One requested assignment change, recorded after the write succeeds.
#[derive(Debug, Clone)]
pub(crate) struct AssignmentChange {
    /// The principal the assignment names.
    pub(crate) principal: UserOrRoleId,
    /// The relation written or deleted.
    pub(crate) relation: Wire<AssignmentRelation>,
    /// Whether the assignment was written (`true`) or deleted (`false`).
    pub(crate) created: bool,
}

/// Dispatch one assignment operation record off the caller's path.
pub(crate) fn emit_assignment_record(
    events: &EventDispatcher,
    operation: AssignmentOperation,
    origin: RecordOrigin,
    context: AssignmentChangeContextRecord<'static>,
    message: &'static str,
) {
    if !lakekeeper::audit::enabled() {
        return;
    }
    let events = events.clone();
    tokio::spawn(async move {
        OperationRecord::<lakekeeper::Lakekeeper>::new(
            operation.as_wire(),
            origin,
            AuditOutcome::Success.as_wire(),
        )
        .context(context)
        .message(message)
        .dispatch(&events)
        .await;
    });
}

/// Emit one completed-operation record per requested assignment change, resolving principal
/// snapshots and the actor best-effort from the catalog.
pub(crate) async fn emit_assignment_changes<C: CatalogStore>(
    events: &EventDispatcher,
    catalog_state: C::State,
    request_metadata: &RequestMetadata,
    target: IdentitySnapshotRecord<'static>,
    changes: Vec<AssignmentChange>,
) {
    if changes.is_empty() || !lakekeeper::audit::enabled() {
        return;
    }
    let mut unique: Vec<UserOrRoleId> = Vec::new();
    for change in &changes {
        if !unique.contains(&change.principal) {
            unique.push(change.principal.clone());
        }
    }
    let reader = CatalogStoreReader::<C>::new(catalog_state);
    let resolved = resolve_principals(Some(&reader), request_metadata, &unique).await;
    let origin = actor_origin(request_metadata, Some(&reader), true).await;
    let subjects: HashMap<UserOrRoleId, SubjectRecord<'static>> =
        unique.into_iter().zip(resolved).collect();
    for change in changes {
        let Some(principal) = subjects.get(&change.principal).cloned() else {
            continue;
        };
        let (operation, message) = assignment_operation(change.created);
        emit_assignment_record(
            events,
            operation,
            origin.clone(),
            AssignmentChangeContextRecord {
                resource: target.clone(),
                principal,
                relation: change.relation,
            },
            message,
        );
    }
}

fn assignment_operation(created: bool) -> (AssignmentOperation, &'static str) {
    if created {
        (AssignmentOperation::AssignmentCreated, "Assignment created")
    } else {
        (AssignmentOperation::AssignmentDeleted, "Assignment deleted")
    }
}

/// Build one assignment operation record for Lakekeeper's audit fixture tests.
///
/// # Panics
///
/// If the fixed fixture user id is invalid, which it never is.
#[cfg(any(test, feature = "test-utils"))]
#[must_use]
pub fn fixture_assignment_record(
    created: bool,
    resource: lakekeeper::audit::IdentitySnapshotRecord<'static>,
    principal: lakekeeper::audit::SubjectRecord<'static>,
    relation: lakekeeper::audit::AssignmentRelation,
) -> lakekeeper::audit::OperationRecord<lakekeeper::Lakekeeper> {
    let (operation, message) = assignment_operation(created);
    let actor = UserId::try_from("oidc~alice").expect("the fixture user id is valid");
    let origin = RecordOrigin::without_request(ActorRecord::principal(&actor));
    OperationRecord::<lakekeeper::Lakekeeper>::new(
        operation.as_wire(),
        origin,
        AuditOutcome::Success.as_wire(),
    )
    .context(AssignmentChangeContextRecord {
        resource,
        principal,
        relation: relation.as_wire(),
    })
    .message(message)
}

#[cfg(test)]
mod tests {
    use lakekeeper::{
        ProjectId, WarehouseId,
        audit::SubjectRecord,
        service::{NamespaceId, RoleId, TableId, TagDefinitionId, UserId, authz::ResourceType},
    };
    use serde_json::json;

    use super::*;

    #[test]
    fn partial_targets_carry_only_the_ids_the_endpoint_holds() {
        let project = ProjectId::new_random();
        let warehouse = WarehouseId::new_random();
        let namespace = NamespaceId::new_random();
        let tag = TagDefinitionId::new_random();

        assert_eq!(
            serde_json::to_value(server_target()).unwrap(),
            json!({"resource_type": "server"})
        );
        assert_eq!(
            serde_json::to_value(project_target(&project)).unwrap(),
            json!({"resource_type": "project", "resource_id": project.to_string()})
        );
        assert_eq!(
            serde_json::to_value(warehouse_target(warehouse)).unwrap(),
            json!({
                "resource_type": "warehouse",
                "resource_id": warehouse.to_string(),
                "warehouse_id": warehouse.to_string(),
            })
        );
        assert_eq!(
            serde_json::to_value(namespace_target(namespace)).unwrap(),
            json!({
                "resource_type": "namespace",
                "resource_id": namespace.to_string(),
                "namespace_id": namespace.to_string(),
            })
        );
        assert_eq!(
            serde_json::to_value(tag_target(tag)).unwrap(),
            json!({"resource_type": "tag-definition", "resource_id": tag.to_string()})
        );

        let id = TableId::new_random();
        assert_eq!(
            serde_json::to_value(tabular_target(ResourceType::Table, &id, warehouse)).unwrap(),
            json!({
                "resource_type": "table",
                "resource_id": id.to_string(),
                "warehouse_id": warehouse.to_string(),
            })
        );

        let role_id = RoleId::new_random();
        assert_eq!(
            serde_json::to_value(role_id_target(role_id)).unwrap(),
            json!({"role": role_id.to_string()})
        );
    }

    #[test]
    fn assignment_change_context_serializes_partial_target_principal_and_relation() {
        let warehouse = WarehouseId::new_random();
        let alice = UserId::new_unchecked("oidc", "alice");
        let context = AssignmentChangeContextRecord {
            resource: warehouse_target(warehouse),
            principal: SubjectRecord::from_user_id(&alice),
            relation: assignment_relation("select"),
        };
        let value = serde_json::to_value(&context).unwrap();
        assert_eq!(
            value,
            json!({
                "resource": {
                    "resource_type": "warehouse",
                    "resource_id": warehouse.to_string(),
                    "warehouse_id": warehouse.to_string(),
                },
                "principal": {
                    "user": "oidc~alice",
                    "provider_id": "oidc",
                    "subject": "alice",
                },
                "relation": "select",
            })
        );
        let text = value.to_string();
        assert!(!text.contains("null"), "{text}");
        assert!(!text.contains("full_name"), "{text}");
        assert!(!text.contains("warehouse_name"), "{text}");
        assert!(!text.contains("\"name\""), "{text}");
    }

    #[test]
    fn every_relation_vocabulary_value_round_trips_through_assignment_relation() {
        for variant in lakekeeper::audit::AssignmentRelation::WIRE_NAMES {
            assert_eq!(assignment_relation(variant).text(), variant);
        }
    }
}
