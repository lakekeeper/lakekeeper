//! A test authorizer decides tag changes with example policies, through the real tag routes.
//! The decisions carry what the policies need: who asks, the tag and its new value, the value
//! the target has, and the tags of the table and of its parents.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use http::StatusCode;
use lakekeeper::{
    ProjectId, WarehouseId,
    api::{
        ApiContext, RequestMetadata, RequestMetadataTestBuilder,
        management::v1::{
            ApiServer,
            tag::{
                AppliedTag, CreateTagDefinitionRequest, ListTagsQuery, Service as _, SetTagRequest,
            },
        },
    },
    axum::{Router, body::Body, http::Request},
    server::NAMESPACE_ID_PROPERTY,
    service::{
        Actor, NamespaceId, State, TableId, Tag, TagDefinitionId, TagScope, TagTarget,
        TagValueKind, UserId,
        authz::{
            CatalogTagAction, TagValueChange, UserOrRole,
            tests::{HidingAuthorizer, TagChangeQuestion},
        },
    },
};
use lakekeeper_integration_tests::{SetupTestCatalog, create_ns, create_table, memory_io_profile};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use sqlx::PgPool;
use tower::ServiceExt as _;
use uuid::Uuid;

type Ctx = ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>;
type Server = ApiServer<PostgresBackend, HidingAuthorizer, SecretsState>;

/// The column the column tags go on.
const COLUMN: &str = "name";

fn user(name: &str) -> UserId {
    UserId::new_unchecked("oidc", name)
}

fn is(subject: Option<&UserOrRole>, name: &str) -> bool {
    subject == Some(&UserOrRole::User(user(name)))
}

fn as_user(name: &str, project_id: &ProjectId) -> RequestMetadata {
    RequestMetadataTestBuilder::builder()
        .actor(Actor::Principal(user(name)))
        .project_id(Some(project_id.clone().into()))
        .build()
}

fn value_of(tag: Option<&Tag>) -> Option<&str> {
    tag.and_then(|tag| tag.value.as_deref())
}

/// The example policies:
///
/// 1. Only `security` may set `sensitivity=restricted`, or remove it.
/// 2. Only `steward` may lower the `sensitivity` of a table: from `restricted` to `internal` or
///    `public`, or from `internal` to `public`. The table decision compares the table's value,
///    its own or the one it inherits, with the new one.
/// 3. Only `privacy` may remove `pii` from a column.
/// 4. A tag change on a table with `domain=finance` needs `finance`.
fn example_policies(question: &TagChangeQuestion<'_>) -> bool {
    match question {
        TagChangeQuestion::Table {
            subject,
            change,
            effective_tags,
        } => {
            let effective_value = |name: &str| {
                effective_tags
                    .iter()
                    .find(|tag| tag.name == name)
                    .and_then(|tag| tag.value.as_deref())
            };
            if effective_value("domain") == Some("finance") && !is(*subject, "finance") {
                return false;
            }
            let lowers_sensitivity = match &change.change {
                TagValueChange::Set(Some(new_value)) if change.tag_name == "sensitivity" => {
                    matches!(
                        (effective_value("sensitivity"), new_value.as_str()),
                        (Some("restricted"), "internal" | "public") | (Some("internal"), "public")
                    )
                }
                _ => false,
            };
            !lowers_sensitivity || is(*subject, "steward")
        }
        TagChangeQuestion::Tag {
            subject,
            definition,
            action,
        } => match (definition.name.as_str(), action) {
            (
                "sensitivity",
                CatalogTagAction::Apply {
                    change: Some(application),
                },
            ) => application.new_value.as_deref() != Some("restricted") || is(*subject, "security"),
            (
                "sensitivity",
                CatalogTagAction::Remove {
                    change: Some(removal),
                },
            ) => {
                value_of(removal.current_tag.as_ref()) != Some("restricted")
                    || is(*subject, "security")
            }
            (
                "pii",
                CatalogTagAction::Remove {
                    change: Some(removal),
                },
            ) if matches!(removal.target, TagTarget::Column { .. }) => {
                removal.current_tag.is_none() || is(*subject, "privacy")
            }
            // Every other change, and the question about no specific change that the
            // allowed-actions listing asks.
            _ => true,
        },
    }
}

/// `Ok` for a success, the status code of a failure.
fn outcome<T>(result: lakekeeper::api::Result<T>) -> Result<(), u16> {
    result.map(|_| ()).map_err(|err| err.error.code)
}

/// A warehouse with the namespace `governed`, which holds the tables `customers` and `ledger`,
/// and the definitions `sensitivity`, `pii` and `domain`.
struct Fixture {
    ctx: Ctx,
    project_id: ProjectId,
    warehouse_id: WarehouseId,
    governed: NamespaceId,
    customers: TableId,
    ledger: TableId,
    sensitivity: TagDefinitionId,
}

async fn fixture(pool: PgPool, authz: HidingAuthorizer) -> Fixture {
    let (ctx, warehouse): (Ctx, _) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(authz)
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = (*warehouse.project_id).clone();
    let prefix = warehouse.warehouse_id.to_string();
    let namespace = create_ns(ctx.clone(), prefix.clone(), "governed".to_string()).await;
    let governed = NamespaceId::from(
        Uuid::parse_str(&namespace.properties.unwrap()[NAMESPACE_ID_PROPERTY]).unwrap(),
    );
    let mut table_ids = Vec::new();
    for name in ["customers", "ledger"] {
        let table = create_table(ctx.clone(), &prefix, "governed", name, false)
            .await
            .unwrap();
        table_ids.push(TableId::from(table.metadata.uuid()));
    }
    let mut definition_ids = Vec::new();
    for (name, scope, value_kind, allowed_values) in [
        (
            "sensitivity",
            vec![TagScope::Namespace, TagScope::Table],
            TagValueKind::Enumerated,
            Some(vec![
                "public".to_string(),
                "internal".to_string(),
                "restricted".to_string(),
            ]),
        ),
        ("pii", vec![TagScope::Column], TagValueKind::Marker, None),
        (
            "domain",
            vec![TagScope::Table],
            TagValueKind::FreeText,
            None,
        ),
    ] {
        let definition = Server::create_tag_definition(
            CreateTagDefinitionRequest {
                name: name.to_string(),
                description: None,
                scope,
                value_kind,
                allowed_values,
            },
            ctx.clone(),
            as_user("admin", &project_id),
        )
        .await
        .unwrap();
        definition_ids.push(definition.id);
    }
    Fixture {
        ctx,
        project_id,
        warehouse_id: warehouse.warehouse_id,
        governed,
        customers: table_ids[0],
        ledger: table_ids[1],
        sensitivity: definition_ids[0],
    }
}

impl Fixture {
    async fn set_namespace_tag(&self, user: &str, tag: &str, value: &str) -> Result<(), u16> {
        outcome(
            Server::set_namespace_tag(
                self.warehouse_id,
                self.governed,
                tag.to_string(),
                SetTagRequest {
                    value: Some(value.to_string()),
                },
                self.ctx.clone(),
                as_user(user, &self.project_id),
            )
            .await,
        )
    }

    async fn delete_namespace_tag(&self, user: &str, tag: &str) -> Result<(), u16> {
        outcome(
            Server::delete_namespace_tag(
                self.warehouse_id,
                self.governed,
                tag.to_string(),
                self.ctx.clone(),
                as_user(user, &self.project_id),
            )
            .await,
        )
    }

    async fn set_table_tag(
        &self,
        user: &str,
        table_id: TableId,
        tag: &str,
        value: &str,
    ) -> lakekeeper::api::Result<AppliedTag> {
        Server::set_table_tag(
            self.warehouse_id,
            table_id,
            tag.to_string(),
            SetTagRequest {
                value: Some(value.to_string()),
            },
            self.ctx.clone(),
            as_user(user, &self.project_id),
        )
        .await
    }

    async fn set_column_tag(&self, user: &str, table_id: TableId, tag: &str) -> Result<(), u16> {
        outcome(
            Server::set_table_column_tag(
                self.warehouse_id,
                table_id,
                COLUMN.to_string(),
                tag.to_string(),
                SetTagRequest { value: None },
                self.ctx.clone(),
                as_user(user, &self.project_id),
            )
            .await,
        )
    }

    async fn delete_column_tag(&self, user: &str, table_id: TableId, tag: &str) -> Result<(), u16> {
        outcome(
            Server::delete_table_column_tag(
                self.warehouse_id,
                table_id,
                COLUMN.to_string(),
                tag.to_string(),
                self.ctx.clone(),
                as_user(user, &self.project_id),
            )
            .await,
        )
    }

    /// The tags set on the table itself, as name and value.
    async fn table_tags(&self, table_id: TableId) -> Vec<(String, Option<String>)> {
        Server::list_table_tags(
            self.warehouse_id,
            table_id,
            self.ctx.clone(),
            as_user("admin", &self.project_id),
            ListTagsQuery::default(),
        )
        .await
        .unwrap()
        .tags
        .into_iter()
        .map(|tag| (tag.name, tag.value))
        .collect()
    }

    /// The actions `user` may take on the definition `tag_definition_id`, sorted, through the
    /// built router.
    async fn tag_definition_actions(
        &self,
        user: &str,
        tag_definition_id: TagDefinitionId,
    ) -> Vec<String> {
        let router: Router = Router::new()
            .nest(
                "/management/v1",
                Server::new_v1_router(&self.ctx.v1_state.authz),
            )
            .with_state(self.ctx.clone());
        let response = router
            .oneshot(
                Request::builder()
                    .uri(format!(
                        "/management/v1/tag-definition/{tag_definition_id}/actions"
                    ))
                    .extension(as_user(user, &self.project_id))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = lakekeeper::axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let mut actions: Vec<String> = body["allowed-actions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|action| action["action"].as_str().unwrap().to_string())
            .collect();
        actions.sort_unstable();
        actions
    }
}

/// Each example policy allows the team it names and denies anyone else, on the tag decision
/// or on the table decision. A denied change writes nothing.
#[lakekeeper_storage_postgres::db_test]
async fn test_example_policies_decide_tag_changes(pool: PgPool) {
    let authz = HidingAuthorizer::new().with_tag_change_policy(example_policies);
    let f = fixture(pool, authz.clone()).await;
    let (customers, ledger) = (f.customers, f.ledger);

    // 1. Only `security` sets or removes `sensitivity=restricted`, also when the tag already
    // has the value.
    assert_eq!(
        f.set_namespace_tag("analyst", "sensitivity", "restricted")
            .await,
        Err(403)
    );
    assert_eq!(
        f.set_namespace_tag("security", "sensitivity", "restricted")
            .await,
        Ok(())
    );
    assert_eq!(
        f.set_namespace_tag("analyst", "sensitivity", "restricted")
            .await,
        Err(403)
    );
    assert_eq!(
        f.set_namespace_tag("security", "sensitivity", "restricted")
            .await,
        Ok(())
    );
    assert_eq!(
        f.delete_namespace_tag("analyst", "sensitivity").await,
        Err(403)
    );

    // 2. Only `steward` lowers `sensitivity`: through the value `customers` inherits from the
    // namespace, then through its own value. The change names the tag as its definition does,
    // whatever case the request uses.
    for tag in ["sensitivity", "SENSITIVITY"] {
        assert_eq!(
            outcome(f.set_table_tag("analyst", customers, tag, "public").await),
            Err(403),
            "{tag}"
        );
    }
    assert_eq!(
        outcome(
            f.set_table_tag("steward", customers, "sensitivity", "public")
                .await
        ),
        Ok(())
    );
    assert_eq!(
        outcome(
            f.set_table_tag("analyst", customers, "sensitivity", "internal")
                .await
        ),
        Ok(())
    );
    assert_eq!(
        outcome(
            f.set_table_tag("analyst", customers, "sensitivity", "public")
                .await
        ),
        Err(403)
    );

    // 3. Only `privacy` removes `pii` from a column. Removing it once it is gone is decided,
    // with the tag not set, which the policy allows.
    assert_eq!(f.set_column_tag("analyst", customers, "pii").await, Ok(()));
    assert_eq!(
        f.delete_column_tag("analyst", customers, "pii").await,
        Err(403)
    );
    assert_eq!(
        f.delete_column_tag("privacy", customers, "pii").await,
        Ok(())
    );
    assert_eq!(
        f.delete_column_tag("analyst", customers, "pii").await,
        Ok(())
    );
    authz.block_action("tag:Remove");
    assert_eq!(
        f.delete_column_tag("analyst", customers, "pii").await,
        Err(403)
    );
    authz.unblock_action("tag:Remove");

    // 4. A change on `ledger` needs `finance` once the table has `domain=finance`.
    assert_eq!(
        outcome(
            f.set_table_tag("analyst", ledger, "domain", "finance")
                .await
        ),
        Ok(())
    );
    assert_eq!(f.set_column_tag("analyst", ledger, "pii").await, Err(403));
    assert_eq!(f.set_column_tag("finance", ledger, "pii").await, Ok(()));

    assert_eq!(
        f.table_tags(customers).await,
        vec![("sensitivity".to_string(), Some("internal".to_string()))]
    );
}

/// A tag change answers for its table before its tag, whether or not the tag exists: a hidden
/// table answers that the table does not exist, a refused `manage_tags` that the caller may
/// not change its tags. Only a change the table allows answers that the tag does not exist, so
/// the answer tells no other caller which tag names exist. A name no definition can have, one
/// with a NUL character, answers the same way.
#[lakekeeper_storage_postgres::db_test]
async fn test_a_tag_change_answers_for_its_table_before_its_tag(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let f = fixture(pool, authz.clone()).await;
    let error_of = |result: lakekeeper::api::Result<AppliedTag>| {
        let error = result.expect_err("the change must fail").error;
        (error.code, error.r#type)
    };

    let customers = format!("table:{}/{}", f.warehouse_id, f.customers);
    authz.hide(&customers);
    for tag in ["sensitivity", "missing", "miss\0ing"] {
        assert_eq!(
            error_of(
                f.set_table_tag("analyst", f.customers, tag, "internal")
                    .await
            ),
            (404, "NoSuchTableException".to_string()),
            "hidden table, tag {tag}"
        );
    }
    authz.unhide(&customers);

    authz.block_action("table:ManageTags");
    for tag in ["sensitivity", "missing", "miss\0ing"] {
        assert_eq!(
            error_of(
                f.set_table_tag("analyst", f.customers, tag, "internal")
                    .await
            ),
            (403, "TableActionForbidden".to_string()),
            "refused manage_tags, tag {tag}"
        );
    }
    authz.unblock_action("table:ManageTags");

    for tag in ["missing", "miss\0ing"] {
        assert_eq!(
            error_of(
                f.set_table_tag("analyst", f.customers, tag, "internal")
                    .await
            ),
            (404, "TagNameNotFound".to_string()),
            "allowed change, tag {tag}"
        );
    }
}

/// The allowed-actions listing of a definition asks about no specific change: a policy that
/// allows `apply` and `remove` only without a change leaves them in it.
#[lakekeeper_storage_postgres::db_test]
async fn test_definition_listing_asks_about_no_change(pool: PgPool) {
    let only_without_a_change = |question: &TagChangeQuestion<'_>| {
        matches!(
            question,
            TagChangeQuestion::Tag {
                action: CatalogTagAction::Apply { change: None }
                    | CatalogTagAction::Remove { change: None },
                ..
            }
        )
    };
    let f = fixture(
        pool,
        HidingAuthorizer::new().with_tag_change_policy(only_without_a_change),
    )
    .await;

    assert_eq!(
        f.tag_definition_actions("analyst", f.sensitivity).await,
        vec![
            "apply",
            "delete",
            "read",
            "read_attachments",
            "read_grants",
            "remove",
            "update"
        ]
    );
}

/// Two changes of one tag at the same time both read `internal` before either writes. The
/// first write wins. The other fails with a conflict the client can retry, and the tag keeps
/// the winner's value.
#[lakekeeper_storage_postgres::db_test]
async fn test_concurrent_tag_changes_conflict(pool: PgPool) {
    let waiting = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let authz = HidingAuthorizer::new().with_check_hook({
        let waiting = waiting.clone();
        move || {
            // Each of the next `waiting` checks waits for another. A tag change makes its
            // first check after it read the tag.
            let wait = waiting
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok();
            let barrier = barrier.clone();
            Box::pin(async move {
                if wait {
                    barrier.wait().await;
                }
            })
        }
    });
    let f = fixture(pool, authz).await;
    f.set_table_tag("analyst", f.customers, "sensitivity", "internal")
        .await
        .unwrap();

    waiting.store(2, Ordering::SeqCst);
    // A change that fails before its check leaves the other waiting at the barrier.
    let (public, restricted) = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        tokio::join!(
            f.set_table_tag("analyst", f.customers, "sensitivity", "public"),
            f.set_table_tag("analyst", f.customers, "sensitivity", "restricted"),
        )
    })
    .await
    .expect("both changes reach their checks and finish");

    let (winner, loser) = match (public, restricted) {
        (Ok(winner), Err(loser)) | (Err(loser), Ok(winner)) => (winner, loser),
        other => panic!("expected one success and one conflict, got {other:?}"),
    };
    assert_eq!(loser.error.code, StatusCode::CONFLICT.as_u16());
    assert_eq!(loser.error.r#type, "ConcurrentUpdateError");
    assert_eq!(
        f.table_tags(f.customers).await,
        vec![("sensitivity".to_string(), winner.value)]
    );
}
