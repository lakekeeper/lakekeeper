//! The entries of an authorization record: the requested action, each other decision the request
//! needed, and the extras, each with the policies of its own decision.
//!
//! The authorizer names a policy of its own for each question, so an expected line pins the
//! purpose, the question, the verdict and whose policies the entry shows.

use std::{collections::HashMap, sync::Arc};

use iceberg::{NamespaceIdent, TableIdent, TableUpdate};
use iceberg_ext::catalog::rest::{
    CommitTableRequest, CommitTransactionRequest, ErrorModel, RenameTableRequest,
};
use lakekeeper::{
    MatchedEngines, TrinoEngineConfig, TrustedEngine, WarehouseId,
    api::{
        ApiContext, RequestMetadata,
        data::v1::generic_tables::{
            GenericTableService as _, RenameGenericTableRequest, RenameGenericTableTarget,
        },
        iceberg::{
            types::{DropParams, Prefix, ReferencingView},
            v1::{
                ListTablesQuery, NamespaceParameters, TableParameters,
                tables::{DataAccessMode, LoadTableRequest, TablesService as _},
                views::ViewService as _,
            },
        },
        management::v1::{
            ApiServer,
            check::{
                CatalogActionCheckItem, CatalogActionCheckOperation,
                CatalogActionsBatchCheckRequest, TabularIdentOrUuid, UserOrRole, check_internal,
            },
            warehouse::{Service as _, TabularDeleteProfile, UndropTabularsRequest},
        },
    },
    server::{CatalogServer, NAMESPACE_ID_PROPERTY},
    service::{
        ArcProjectId, CatalogTabularOps as _, State, TableId, TabularId, TabularListFlags, UserId,
        authz::{CatalogTableAction, DeterminingFactor, UserOrRoleId, tests::HidingAuthorizer},
        events::{Authorization, AuthorizationPurpose, EventListener},
    },
};
use lakekeeper_integration_tests::{
    CapturingAuthzListener, create_generic_table, create_ns, create_table, create_view,
    create_view_request, memory_io_profile, random_request_metadata, setup,
};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use sqlx::PgPool;

mod handlers;

struct Fixture {
    ctx: ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>,
    authz: HidingAuthorizer,
    listener: Arc<CapturingAuthzListener>,
    warehouse_id: WarehouseId,
    project_id: ArcProjectId,
    /// The object of each test name, as the authorizer names it: `table:<warehouse>/<id>`.
    objects: HashMap<&'static str, String>,
    /// The tabulars, by their test names.
    tabulars: HashMap<&'static str, TabularId>,
}

/// A warehouse `w` with the namespaces `a` and `b`. In `a`, the tables `t1` and `t2`, the view
/// `v1` and the generic table `g1`.
async fn fixture(pool: PgPool) -> Fixture {
    let authz = HidingAuthorizer::new();
    let (ctx, warehouse) = setup(
        pool,
        memory_io_profile(),
        None,
        authz.clone(),
        TabularDeleteProfile::Soft {
            expiration_seconds: chrono::Duration::seconds(300),
        },
        Some(UserId::new_unchecked("oidc", "test-user-id")),
        1,
        None,
    )
    .await;
    let warehouse_id = warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();
    let mut objects = HashMap::from([("w", format!("warehouse:{warehouse_id}"))]);
    for name in ["a", "b"] {
        let ns = create_ns(ctx.clone(), prefix.clone(), name.to_string()).await;
        let id = &ns.properties.as_ref().unwrap()[NAMESPACE_ID_PROPERTY];
        objects.insert(name, format!("namespace:{id}"));
    }
    let mut tabulars = HashMap::new();
    for name in ["t1", "t2"] {
        let table = create_table(ctx.clone(), &prefix, "a", name, false)
            .await
            .unwrap();
        let id = table.metadata.uuid();
        objects.insert(name, format!("table:{warehouse_id}/{id}"));
        tabulars.insert(name, TabularId::Table(id.into()));
    }
    let view = create_view(ctx.clone(), &prefix, "a", "v1", None)
        .await
        .unwrap();
    let view_id = view.metadata.uuid();
    tabulars.insert("v1", TabularId::View(view_id.into()));
    objects.insert("v1", format!("view:{warehouse_id}/{view_id}"));
    create_generic_table(ctx.clone(), prefix.clone(), "a", "g1")
        .await
        .unwrap();
    let generic_table_id = PostgresBackend::get_generic_table_info(
        warehouse_id,
        ident("a", "g1"),
        TabularListFlags::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .tabular_id;
    tabulars.insert("g1", TabularId::GenericTable(generic_table_id));
    objects.insert(
        "g1",
        format!("generic_table:{warehouse_id}/{generic_table_id}"),
    );

    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;
    authz.name_policies(true);
    Fixture {
        ctx,
        authz,
        listener,
        warehouse_id,
        project_id: warehouse.project_id,
        objects,
        tabulars,
    }
}

/// A request of `user` that comes through a trusted engine.
fn engine_request(user: &str) -> RequestMetadata {
    let mut metadata = RequestMetadata::test_user(UserId::new_unchecked("test-idp", user));
    metadata.set_engines(MatchedEngines::single(TrustedEngine::Trino(
        TrinoEngineConfig {
            owner_property: "trino.run-as-owner".to_string(),
            identities: HashMap::new(),
        },
    )));
    metadata
}

fn ident(namespace: &str, name: &str) -> TableIdent {
    TableIdent::new(NamespaceIdent::new(namespace.to_string()), name.to_string())
}

impl Fixture {
    fn prefix(&self) -> Prefix {
        Prefix(self.warehouse_id.to_string())
    }

    fn hide(&self, name: &str) {
        self.authz.hide(&self.objects[name]);
    }

    fn fail_policy_in(&self, name: &str, action: &str) {
        self.authz
            .fail_policy_in(&format!("{} {action}", self.objects[name]));
    }

    /// The entries of the one record written, allowed or refused, as lines.
    async fn the_record(&self, allowed: bool) -> Vec<String> {
        let counts = (usize::from(allowed), usize::from(!allowed));
        assert_eq!(
            self.listener.settled_counts(counts.0, counts.1).await,
            counts
        );
        let (succeeded, failed) = self.listener.recorded_authorizations();
        let entries = succeeded.into_iter().chain(failed).next().unwrap();
        entries.iter().map(|entry| self.line(entry)).collect()
    }

    /// `<purpose> <action> on <object>: <verdict>`, then `by` and the deciding policies or rule, then
    /// `failed` and the failed ones. Ids are written as the names of the fixture.
    fn line(&self, entry: &Authorization) -> String {
        let purpose = match entry.purpose {
            AuthorizationPurpose::Requested => "requested",
            AuthorizationPurpose::Required => "required",
            AuthorizationPurpose::Response => "response",
        };
        let last_field = entry.entity.fields.last().unwrap();
        let verdict = match entry.allowed {
            Some(true) => "yes",
            Some(false) => "no",
            None => "no answer",
        };
        let mut line = format!(
            "{purpose} {} on {}: {verdict}",
            entry.action.action_name, last_field.value
        );
        if let Some(principal) = &entry.for_principal {
            let UserOrRoleId::User(user) = principal else {
                panic!("unexpected principal {principal:?}");
            };
            line = format!("{line} for {}", user.subject_in_idp());
        }
        for factor in &entry.determined_by {
            let factor = match factor {
                DeterminingFactor::Policy { policy_id, .. } => policy_id.clone(),
                DeterminingFactor::CatalogRule { rule } => format!("rule {rule}"),
                other @ (DeterminingFactor::SystemAuthority { .. }
                | DeterminingFactor::AdmissionGate { .. }) => {
                    panic!("unexpected factor {other:?}")
                }
            };
            line = format!("{line} by [{factor}]");
        }
        for error in &entry.evaluation_errors {
            line = format!("{line} failed [{}]", error.policy_id);
        }
        for (name, object) in &self.objects {
            line = line.replace(object, name);
        }
        for (name, object) in &self.objects {
            let id = object.rsplit([':', '/']).next().unwrap();
            line = line.replace(id, name);
        }
        line
    }

    async fn undrop(&self, names: &[&str]) -> Result<(), ErrorModel> {
        ApiServer::undrop_tabulars(
            self.warehouse_id,
            random_request_metadata(),
            UndropTabularsRequest {
                targets: names.iter().map(|name| self.tabulars[name]).collect(),
            },
            self.ctx.clone(),
        )
        .await
        .map_err(|e| e.error)
    }

    async fn rename_table(&self, source: TableIdent, to: TableIdent) -> Result<(), ErrorModel> {
        CatalogServer::rename_table(
            Some(self.prefix()),
            RenameTableRequest {
                source,
                destination: to,
            },
            self.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .map_err(|e| e.error)
    }

    async fn commit(&self, names: &[&str]) -> Result<(), ErrorModel> {
        CatalogServer::commit_transaction(
            Some(self.prefix()),
            CommitTransactionRequest {
                table_changes: names
                    .iter()
                    .map(|name| CommitTableRequest {
                        identifier: Some(ident("a", name)),
                        requirements: vec![],
                        updates: vec![],
                    })
                    .collect(),
            },
            self.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .map_err(|e| e.error)
    }

    /// The entries of every record, the allowed ones first, as lines.
    async fn records(&self, allowed: usize, refused: usize) -> Vec<Vec<String>> {
        assert_eq!(
            self.listener.settled_counts(allowed, refused).await,
            (allowed, refused)
        );
        let (succeeded, failed) = self.listener.recorded_authorizations();
        succeeded
            .iter()
            .chain(&failed)
            .map(|entries| entries.iter().map(|entry| self.line(entry)).collect())
            .collect()
    }

    /// Loads `t1` through `views`, as a user whose trusted engine runs views as their owner.
    async fn load_t1(&self, views: &[&str]) -> Result<(), ErrorModel> {
        let views = views
            .iter()
            .map(|view| ReferencingView::new(ident("a", view)))
            .collect::<Vec<_>>();
        CatalogServer::load_table(
            TableParameters {
                prefix: Some(self.prefix()),
                table: ident("a", "t1"),
            },
            LoadTableRequest::builder()
                .referenced_by((!views.is_empty()).then_some(views))
                .build(),
            self.ctx.clone(),
            engine_request("alice"),
        )
        .await
        .map(|_| ())
        .map_err(|e| e.error)
    }

    /// Creates the view `owned`, which the engine runs as the user `bob`.
    async fn create_owned_view(&mut self) {
        let mut request = create_view_request(Some("owned"), None);
        request
            .properties
            .insert("trino.run-as-owner".to_string(), "bob".to_string());
        let view = CatalogServer::create_view(
            NamespaceParameters {
                prefix: Some(self.prefix()),
                namespace: NamespaceIdent::new("a".to_string()),
            },
            request,
            self.ctx.clone(),
            DataAccessMode::ClientManaged,
            engine_request("engine"),
        )
        .await
        .unwrap();
        let id = view.metadata.uuid();
        let object = format!("view:{}/{id}", self.warehouse_id);
        self.objects.insert("owned", object);
        // The create, and the access to the new view.
        let _ = self.listener.settled_counts(1, 0).await;
        self.listener.clear();
    }

    async fn drop_t1(&self) -> Result<(), ErrorModel> {
        CatalogServer::drop_table(
            TableParameters {
                prefix: Some(self.prefix()),
                table: ident("a", "t1"),
            },
            DropParams {
                purge_requested: false,
                force: false,
            },
            self.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .map_err(|e| e.error)
    }

    async fn list_tables(&self, namespace: &str) -> Result<usize, ErrorModel> {
        CatalogServer::list_tables(
            NamespaceParameters {
                prefix: Some(self.prefix()),
                namespace: NamespaceIdent::new(namespace.to_string()),
            },
            ListTablesQuery::default(),
            self.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .map(|response| response.identifiers.len())
        .map_err(|e| e.error)
    }
}

/// A warehouse the caller may not use refuses an undrop. The record shows that, and what each
/// `undrop` was answered. Whether the caller can see the tables had no effect.
#[lakekeeper_storage_postgres::db_test]
async fn an_undrop_below_a_refused_warehouse_lists_the_warehouse_decision(pool: PgPool) {
    let f = fixture(pool).await;
    f.authz.block_action("warehouse:Use");
    f.authz.block_action("table:Undrop");

    let error = f.undrop(&["t1", "t2"]).await.unwrap_err();

    assert_eq!(error.code, 404);
    assert_eq!(
        f.the_record(false).await,
        vec![
            "requested undrop on t1: no by [t1 Undrop]",
            "requested undrop on t2: no by [t2 Undrop]",
            "required use on w: no by [w Use]",
        ]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn an_undrop_lists_every_decision_it_needed(pool: PgPool) {
    let f = fixture(pool).await;
    for name in ["t1", "t2"] {
        CatalogServer::drop_table(
            TableParameters {
                prefix: Some(f.prefix()),
                table: ident("a", name),
            },
            DropParams {
                purge_requested: false,
                force: false,
            },
            f.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .unwrap();
    }
    assert_eq!(f.listener.settled_counts(2, 0).await, (2, 0));

    f.undrop(&["t1", "t2"]).await.unwrap();

    assert_eq!(f.listener.settled_counts(3, 0).await, (3, 0));
    let (succeeded, _) = f.listener.recorded_authorizations();
    let undrop: Vec<_> = succeeded[2].iter().map(|entry| f.line(entry)).collect();
    assert_eq!(
        undrop,
        vec![
            "requested undrop on t1: yes by [t1 Undrop]",
            "requested undrop on t2: yes by [t2 Undrop]",
            "required use on w: yes by [w Use]",
            "required get_metadata on t1: yes by [t1 GetMetadata]",
            "required get_metadata on t2: yes by [t2 GetMetadata]",
        ]
    );
}

/// A table that does not exist refuses by rule: no policy decided.
#[lakekeeper_storage_postgres::db_test]
async fn a_missing_object_refuses_the_requested_action_without_a_policy(pool: PgPool) {
    let f = fixture(pool).await;

    f.commit(&["t1", "missing"]).await.unwrap_err();

    assert_eq!(
        f.the_record(false).await,
        vec![
            "requested commit on t1: yes by [t1 Commit]",
            "requested commit on missing: no",
            "required get_metadata on t1: yes by [t1 GetMetadata]",
        ]
    );
}

/// Each table of a commit has one entry for its own commit, not one for each pair of a table and
/// an action.
#[lakekeeper_storage_postgres::db_test]
async fn a_commit_of_several_tables_lists_each_table_once(pool: PgPool) {
    let f = fixture(pool).await;

    f.commit(&["t1", "t2"]).await.unwrap();

    assert_eq!(
        f.the_record(true).await,
        vec![
            "requested commit on t1: yes by [t1 Commit]",
            "requested commit on t2: yes by [t2 Commit]",
            "required get_metadata on t1: yes by [t1 GetMetadata]",
            "required get_metadata on t2: yes by [t2 GetMetadata]",
        ]
    );
}

/// An authorizer that cannot answer decided nothing.
#[lakekeeper_storage_postgres::db_test]
async fn a_commit_the_authorizer_did_not_answer_has_no_verdict(pool: PgPool) {
    let f = fixture(pool).await;
    f.authz.fail_table_checks();

    let error = f.commit(&["t1", "t2"]).await.unwrap_err();

    assert_eq!(error.code, 503);
    assert_eq!(
        f.the_record(false).await,
        vec![
            "requested commit on t1: no answer",
            "requested commit on t2: no answer",
        ]
    );
}

/// A move asks `rename` and whether the caller can see the table twice. Each question has one
/// entry.
#[lakekeeper_storage_postgres::db_test]
async fn a_move_lists_each_decision_once(pool: PgPool) {
    let f = fixture(pool).await;

    f.rename_table(ident("a", "t1"), ident("b", "t1"))
        .await
        .unwrap();

    assert_eq!(
        f.the_record(true).await,
        vec![
            "requested move on t1: yes by [t1 Move]",
            "required get_metadata on t1: yes by [t1 GetMetadata]",
            "required rename on t1: yes by [t1 Rename]",
            "required get_metadata on b: yes by [b GetMetadata]",
            "required create_table on b: yes by [b CreateTable]",
            "required accept_moved_tabular on b: yes by [b AcceptMovedTabular]",
        ]
    );
}

/// The destination refuses the move while `move` itself is allowed: the record is refused, and
/// says which of the two did it.
#[lakekeeper_storage_postgres::db_test]
async fn a_move_the_destination_refuses_keeps_the_verdict_of_move(pool: PgPool) {
    let f = fixture(pool).await;
    f.authz.block_action("namespace:AcceptMovedTabular");

    let error = f
        .rename_table(ident("a", "t1"), ident("b", "t1"))
        .await
        .unwrap_err();

    assert_eq!(error.code, 403);
    assert_eq!(
        f.the_record(false).await,
        vec![
            "requested move on t1: yes by [t1 Move]",
            "required get_metadata on t1: yes by [t1 GetMetadata]",
            "required rename on t1: yes by [t1 Rename]",
            "required get_metadata on b: yes by [b GetMetadata]",
            "required create_table on b: yes by [b CreateTable]",
            "required accept_moved_tabular on b: no by [b AcceptMovedTabular]",
        ]
    );
}

/// `move` refuses the request. The answer of the destination, asked at the same time, had no
/// effect: it is listed only if a policy failed in it.
#[lakekeeper_storage_postgres::db_test]
async fn a_refused_move_leaves_out_the_answer_without_effect(pool: PgPool) {
    let f = fixture(pool).await;
    f.authz.block_action("table:Move");
    for _ in 0..2 {
        f.rename_table(ident("a", "t1"), ident("b", "t1"))
            .await
            .unwrap_err();
        f.fail_policy_in("b", "AcceptMovedTabular");
    }

    let had_effect = [
        "requested move on t1: no by [t1 Move]",
        "required get_metadata on t1: yes by [t1 GetMetadata]",
        "required rename on t1: yes by [t1 Rename]",
        "required get_metadata on b: yes by [b GetMetadata]",
        "required create_table on b: yes by [b CreateTable]",
    ];
    let failed = "required accept_moved_tabular on b: yes by [b AcceptMovedTabular] failed [b AcceptMovedTabular]";
    assert_eq!(
        f.records(0, 2).await,
        [had_effect.to_vec(), [&had_effect[..], &[failed]].concat()]
    );
}

/// `rename` refuses before `move` is asked: the requested action has no entry.
#[lakekeeper_storage_postgres::db_test]
async fn a_move_refused_before_it_was_asked_has_no_entry(pool: PgPool) {
    let f = fixture(pool).await;
    f.authz.block_action("table:Rename");

    f.rename_table(ident("a", "t1"), ident("b", "t1"))
        .await
        .unwrap_err();

    assert_eq!(
        f.the_record(false).await,
        vec![
            "required get_metadata on t1: yes by [t1 GetMetadata]",
            "required rename on t1: no by [t1 Rename]",
        ]
    );
}

/// The caller cannot see the destination. That the namespace would accept a new table had no
/// effect: a "yes" there would mislead.
#[lakekeeper_storage_postgres::db_test]
async fn a_move_to_a_hidden_namespace_lists_no_unused_yes(pool: PgPool) {
    let f = fixture(pool).await;
    f.authz.block_action("namespace:GetMetadata");

    let error = f
        .rename_table(ident("a", "t1"), ident("b", "t1"))
        .await
        .unwrap_err();

    assert_eq!(error.code, 404);
    assert_eq!(
        f.the_record(false).await,
        vec![
            "required get_metadata on t1: yes by [t1 GetMetadata]",
            "required rename on t1: yes by [t1 Rename]",
            "required get_metadata on b: no by [b GetMetadata]",
        ]
    );
}

/// The authorizer answers for the view of an undrop and fails on the table. The view keeps its
/// verdict.
#[lakekeeper_storage_postgres::db_test]
async fn an_undrop_keeps_the_verdicts_the_authorizer_gave(pool: PgPool) {
    let f = fixture(pool).await;
    f.authz.block_action("view:Undrop");
    f.authz.fail_table_checks();

    let error = f.undrop(&["t1", "v1"]).await.unwrap_err();

    assert_eq!(error.code, 503);
    assert_eq!(
        f.the_record(false).await,
        vec![
            "requested undrop on t1: no answer",
            "requested undrop on v1: no by [v1 Undrop]",
            "required use on w: yes by [w Use]",
        ]
    );
}

/// The record goes through the objects in request order, up to the one that refuses the request:
/// `t2`. That `g1` is hidden too had no effect. Every object keeps its requested action.
#[lakekeeper_storage_postgres::db_test]
async fn an_undrop_lists_visibility_up_to_the_object_that_refuses(pool: PgPool) {
    let f = fixture(pool).await;
    f.hide("t2");
    f.hide("g1");

    let error = f.undrop(&["t1", "t2", "g1"]).await.unwrap_err();

    assert_eq!(error.code, 404);
    assert_eq!(
        f.the_record(false).await,
        vec![
            "requested undrop on t1: yes by [t1 Undrop]",
            "requested undrop on t2: no",
            "requested undrop on g1: no",
            "required use on w: yes by [w Use]",
            "required get_metadata on t1: yes by [t1 GetMetadata]",
            "required get_metadata on t2: no",
        ]
    );
}

/// A hidden object answers before a forbidden one, also when it comes later in the request.
#[lakekeeper_storage_postgres::db_test]
async fn an_undrop_with_a_forbidden_and_a_hidden_object_goes_up_to_the_hidden_one(pool: PgPool) {
    let f = fixture(pool).await;
    f.authz.block_action("table:Undrop");
    f.hide("v1");

    let error = f.undrop(&["t1", "v1", "g1"]).await.unwrap_err();

    assert_eq!(error.code, 404);
    assert_eq!(
        f.the_record(false).await,
        vec![
            "requested undrop on t1: no by [t1 Undrop]",
            "requested undrop on v1: no",
            "requested undrop on g1: yes by [g1 Undrop]",
            "required use on w: yes by [w Use]",
            "required get_metadata on t1: yes by [t1 GetMetadata]",
            "required get_metadata on v1: no",
        ]
    );
}

/// The entries of a large request are put together in linear time: it names more tabulars than a
/// quadratic pass handles in the time given.
#[lakekeeper_storage_postgres::db_test]
async fn a_large_undrop_is_recorded_once_per_tabular(pool: PgPool) {
    const TABLES: usize = 20_000;
    let f = fixture(pool).await;
    let targets = (0..TABLES)
        .map(|_| TabularId::Table(TableId::new_random()))
        .collect();
    let start = std::time::Instant::now();

    let error = ApiServer::undrop_tabulars(
        f.warehouse_id,
        random_request_metadata(),
        UndropTabularsRequest { targets },
        f.ctx.clone(),
    )
    .await
    .unwrap_err();

    assert!(start.elapsed() < std::time::Duration::from_secs(20));
    assert_eq!(error.error.code, 404);
    assert_eq!(f.listener.settled_counts(0, 1).await, (0, 1));
    let (_, failed) = f.listener.recorded_authorizations();
    // One `undrop` per table, and `use` on the warehouse.
    assert_eq!(failed[0].len(), TABLES + 1);
}

/// Within one namespace, `rename` is the action the request asked for.
#[lakekeeper_storage_postgres::db_test]
async fn a_rename_within_a_namespace_requests_rename(pool: PgPool) {
    let f = fixture(pool).await;

    f.rename_table(ident("a", "t1"), ident("a", "t3"))
        .await
        .unwrap();

    assert_eq!(
        f.the_record(true).await,
        vec![
            "requested rename on t1: yes by [t1 Rename]",
            "required get_metadata on t1: yes by [t1 GetMetadata]",
            "required get_metadata on a: yes by [a GetMetadata]",
            "required create_table on a: yes by [a CreateTable]",
        ]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn a_view_move_lists_each_decision_once(pool: PgPool) {
    let f = fixture(pool).await;

    CatalogServer::rename_view(
        Some(f.prefix()),
        RenameTableRequest {
            source: ident("a", "v1"),
            destination: ident("b", "v1"),
        },
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    assert_eq!(
        f.the_record(true).await,
        vec![
            "requested move on v1: yes by [v1 Move]",
            "required get_metadata on v1: yes by [v1 GetMetadata]",
            "required rename on v1: yes by [v1 Rename]",
            "required get_metadata on b: yes by [b GetMetadata]",
            "required create_view on b: yes by [b CreateView]",
            "required accept_moved_tabular on b: yes by [b AcceptMovedTabular]",
        ]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn a_generic_table_move_lists_each_decision_once(pool: PgPool) {
    let f = fixture(pool).await;
    let target = |namespace: &str| RenameGenericTableTarget {
        namespace: vec![namespace.to_string()],
        name: "g1".to_string(),
    };

    CatalogServer::rename_generic_table(
        Some(f.prefix()),
        RenameGenericTableRequest {
            source: target("a"),
            destination: target("b"),
        },
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    assert_eq!(
        f.the_record(true).await,
        vec![
            "requested move on g1: yes by [g1 Move]",
            "required get_metadata on g1: yes by [g1 GetMetadata]",
            "required rename on g1: yes by [g1 Rename]",
            "required get_metadata on b: yes by [b GetMetadata]",
            "required create_generic_table on b: yes by [b CreateGenericTable]",
            "required accept_moved_tabular on b: yes by [b AcceptMovedTabular]",
        ]
    );
}

/// A listing lists whether the caller may list everything, whatever the answer and its reason. If
/// the answer is "no", each table is decided on its own, and the shown ones are listed.
#[lakekeeper_storage_postgres::db_test]
async fn a_listing_lists_the_list_everything_decision_as_an_extra(pool: PgPool) {
    const LISTED: [&str; 2] = [
        "requested list_tables on a: yes by [a ListTables]",
        "required get_metadata on a: yes by [a GetMetadata]",
    ];
    let f = fixture(pool).await;
    f.hide("t2");

    assert_eq!(f.list_tables("a").await.unwrap(), 2);
    let mut expected = LISTED.to_vec();
    expected.push("response list_everything on a: yes by [a ListEverything]");
    assert_eq!(f.the_record(true).await, expected);

    f.authz.block_action("namespace:ListEverything");
    assert_eq!(f.list_tables("a").await.unwrap(), 1);
    assert_eq!(f.listener.settled_counts(2, 0).await, (2, 0));
    let (succeeded, _) = f.listener.recorded_authorizations();
    let second: Vec<_> = succeeded[1].iter().map(|entry| f.line(entry)).collect();
    let mut expected = LISTED.to_vec();
    expected.extend([
        "response list_everything on a: no by [a ListEverything]",
        "response include_in_list on t1: yes by [t1 IncludeInList]",
    ]);
    assert_eq!(second, expected);

    // No policy names a reason.
    f.authz.name_policies(false);
    assert_eq!(f.list_tables("a").await.unwrap(), 1);
    f.fail_policy_in("a", "ListEverything");
    assert_eq!(f.list_tables("a").await.unwrap(), 1);
    assert_eq!(f.listener.settled_counts(4, 0).await, (4, 0));
    let (succeeded, _) = f.listener.recorded_authorizations();
    let last_two: Vec<Vec<_>> = succeeded[2..]
        .iter()
        .map(|record| record.iter().map(|entry| f.line(entry)).collect())
        .collect();
    let listed = |list_everything| {
        [
            "requested list_tables on a: yes",
            "required get_metadata on a: yes",
            list_everything,
            "response include_in_list on t1: yes",
        ]
    };
    assert_eq!(last_two[0], listed("response list_everything on a: no"));
    let failed = "response list_everything on a: no failed [a ListEverything]";
    assert_eq!(last_two[1], listed(failed));
}

/// A policy that failed in a decision that counts is listed with that decision.
#[lakekeeper_storage_postgres::db_test]
async fn a_failed_policy_is_listed_with_its_own_decision(pool: PgPool) {
    let f = fixture(pool).await;
    f.fail_policy_in("t2", "Commit");

    f.commit(&["t1", "t2"]).await.unwrap();

    assert_eq!(
        f.the_record(true).await,
        vec![
            "requested commit on t1: yes by [t1 Commit]",
            "requested commit on t2: yes by [t2 Commit] failed [t2 Commit]",
            "required get_metadata on t1: yes by [t1 GetMetadata]",
            "required get_metadata on t2: yes by [t2 GetMetadata]",
        ]
    );
}

/// The authorizer decides a move on the stored properties of the table. The caller did not send
/// them: the record does not hold them.
#[lakekeeper_storage_postgres::db_test]
async fn a_move_records_no_stored_property(pool: PgPool) {
    let f = fixture(pool).await;
    CatalogServer::commit_transaction(
        Some(f.prefix()),
        CommitTransactionRequest {
            table_changes: vec![CommitTableRequest {
                identifier: Some(ident("a", "t1")),
                requirements: vec![],
                updates: vec![TableUpdate::SetProperties {
                    updates: HashMap::from([("stored".to_string(), "secret".to_string())]),
                }],
            }],
        },
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();

    f.rename_table(ident("a", "t1"), ident("b", "moved"))
        .await
        .unwrap();

    assert_eq!(f.listener.settled_counts(2, 0).await, (2, 0));
    let (succeeded, _) = f.listener.recorded_authorizations();
    let actions: Vec<_> = succeeded[1]
        .iter()
        .map(|entry| entry.action.log_string())
        .collect();
    assert!(!format!("{:?}", succeeded[1]).contains("secret"));
    assert_eq!(actions[4], "create_table(name=moved)");
}

/// Each kind of an undrop asks its own action, and the entries follow the request's order.
#[lakekeeper_storage_postgres::db_test]
async fn an_undrop_of_several_kinds_lists_each_with_its_own_policies(pool: PgPool) {
    let f = fixture(pool).await;
    f.authz.block_action("view:Undrop");

    f.undrop(&["g1", "t1", "v1"]).await.unwrap_err();

    assert_eq!(
        f.the_record(false).await,
        vec![
            "requested undrop on g1: yes by [g1 Undrop]",
            "requested undrop on t1: yes by [t1 Undrop]",
            "requested undrop on v1: no by [v1 Undrop]",
            "required use on w: yes by [w Use]",
            "required get_metadata on g1: yes by [g1 GetMetadata]",
            "required get_metadata on t1: yes by [t1 GetMetadata]",
            "required get_metadata on v1: yes by [v1 GetMetadata]",
        ]
    );
}

/// A refused `list_tables` ends the request: the extra is not asked.
#[lakekeeper_storage_postgres::db_test]
async fn a_refused_listing_lists_no_extra(pool: PgPool) {
    let f = fixture(pool).await;
    f.hide("a");

    f.list_tables("a").await.unwrap_err();

    assert_eq!(
        f.the_record(false).await,
        vec![
            "requested list_tables on a: no",
            "required get_metadata on a: no",
        ]
    );
}

/// A load asks to see the table. What the caller may do with its data only shapes the answer.
#[lakekeeper_storage_postgres::db_test]
async fn a_table_load_lists_the_data_access_as_extras(pool: PgPool) {
    let f = fixture(pool).await;

    f.load_t1(&[]).await.unwrap();
    f.authz.block_action("table:WriteData");
    f.load_t1(&[]).await.unwrap();
    // No policy names a reason.
    f.authz.name_policies(false);
    f.load_t1(&[]).await.unwrap();

    assert_eq!(
        f.records(3, 0).await,
        [
            vec![
                "requested get_metadata on t1: yes by [t1 GetMetadata]",
                "response read_data on t1: yes by [t1 ReadData]",
                "response write_data on t1: yes by [t1 WriteData]",
            ],
            vec![
                "requested get_metadata on t1: yes by [t1 GetMetadata]",
                "response read_data on t1: yes by [t1 ReadData]",
                "response write_data on t1: no by [t1 WriteData]",
            ],
            vec![
                "requested get_metadata on t1: yes",
                "response read_data on t1: yes",
                "response write_data on t1: no",
            ],
        ]
    );
}

/// A refused load gives nothing, so it lists no extra.
#[lakekeeper_storage_postgres::db_test]
async fn a_refused_load_lists_no_extra(pool: PgPool) {
    let f = fixture(pool).await;
    f.hide("t1");

    f.load_t1(&[]).await.unwrap_err();

    assert_eq!(
        f.records(0, 1).await,
        [["requested get_metadata on t1: no"]]
    );
}

/// Behind a view that runs as its owner, the caller needs the view and the owner needs the
/// table. The entries of the table name the owner.
#[lakekeeper_storage_postgres::db_test]
async fn a_load_through_an_owners_view_names_the_owner_on_the_table(pool: PgPool) {
    let mut f = fixture(pool).await;
    f.create_owned_view().await;

    f.load_t1(&["owned"]).await.unwrap();

    assert_eq!(
        f.records(1, 0).await,
        [[
            "requested get_metadata on t1: yes for bob by [t1 GetMetadata]",
            "required get_metadata on owned: yes by [owned GetMetadata]",
            "required select on owned: yes by [owned Select]",
            "response read_data on t1: yes for bob by [t1 ReadData]",
            "response write_data on t1: yes for bob by [t1 WriteData]",
        ]]
    );
}

/// The view refuses the load before the owner's rights on the table have an effect.
#[lakekeeper_storage_postgres::db_test]
async fn a_load_refused_at_the_view_has_no_entry_for_the_table(pool: PgPool) {
    let mut f = fixture(pool).await;
    f.create_owned_view().await;
    f.authz.block_action("view:Select");

    f.load_t1(&["owned"]).await.unwrap_err();

    assert_eq!(
        f.records(0, 1).await,
        [[
            "required get_metadata on owned: yes by [owned GetMetadata]",
            "required select on owned: no by [owned Select]",
        ]]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn a_drop_lists_whether_the_caller_may_see_the_table(pool: PgPool) {
    let f = fixture(pool).await;
    f.hide("t1");
    f.drop_t1().await.unwrap_err();
    f.authz.unhide(&f.objects["t1"]);
    f.drop_t1().await.unwrap();

    let records = f.records(1, 1).await;
    assert_eq!(
        records[0],
        [
            "requested drop on t1: yes by [t1 Drop]",
            "required get_metadata on t1: yes by [t1 GetMetadata]",
        ]
    );
    assert_eq!(
        records[1],
        [
            "requested drop on t1: no",
            "required get_metadata on t1: no",
        ]
    );
}

/// A create returns the new table. A second record says what the response may show of it.
#[lakekeeper_storage_postgres::db_test]
async fn a_create_records_the_access_to_the_new_table(pool: PgPool) {
    let mut f = fixture(pool).await;

    let table = create_table(f.ctx.clone(), f.prefix().0, "a", "t3", false)
        .await
        .unwrap();
    let id = table.metadata.uuid();
    let object = format!("table:{}/{id}", f.warehouse_id);
    f.objects.insert("t3", object);

    let records = f.records(2, 0).await;
    assert_eq!(
        records[0][1..],
        ["required get_metadata on a: yes by [a GetMetadata]"]
    );
    assert_eq!(
        records[1],
        [
            "response get_metadata on t3: yes by [t3 GetMetadata]",
            "response read_data on t3: yes by [t3 ReadData]",
            "response write_data on t3: yes by [t3 WriteData]",
        ]
    );
}

/// A check answers `false` when the caller may not see the destination it names. The record
/// says so; the answer to the caller does not.
#[lakekeeper_storage_postgres::db_test]
async fn a_batch_check_lists_the_visibility_of_a_destination(pool: PgPool) {
    let f = fixture(pool).await;
    f.hide("b");
    let table = |action| CatalogActionCheckOperation::Table {
        action,
        table: TabularIdentOrUuid::Name {
            namespace: NamespaceIdent::new("a".to_string()),
            table: "t1".to_string(),
            warehouse_id: f.warehouse_id,
        },
    };
    let check = |id: &str, operation| CatalogActionCheckItem {
        id: Some(id.to_string()),
        identity: None,
        operation,
    };
    let destination = Arc::new(vec!["b".to_string()]);
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![
            check("move", table(CatalogTableAction::Move { destination })),
            check("read", table(CatalogTableAction::ReadData)),
        ],
        error_on_not_found: false,
    };

    let answer = check_internal(f.ctx.clone(), random_request_metadata(), request)
        .await
        .unwrap();

    let answers: Vec<_> = answer.results.iter().map(|result| result.allowed).collect();
    assert_eq!(answers, [false, true]);
    assert_eq!(f.listener.settled_counts(1, 0).await, (1, 0));
    let (succeeded, _) = f.listener.recorded_authorizations();
    let entries: Vec<_> = succeeded[0]
        .iter()
        .map(|entry| format!("{}: {}", entry.id.as_deref().unwrap(), f.line(entry)))
        .collect();
    assert_eq!(
        entries,
        [
            "move: requested move on t1: no",
            "read: requested read_data on t1: yes by [t1 ReadData]",
            "move: required get_metadata on b: no",
        ]
    );
}

/// What ends a batch does not decide each of its checks: a check without an answer has no verdict.
#[lakekeeper_storage_postgres::db_test]
async fn a_failed_batch_check_has_no_verdicts(pool: PgPool) {
    let f = fixture(pool).await;
    let check = |table: &str| CatalogActionCheckItem {
        id: Some(table.to_string()),
        identity: None,
        operation: CatalogActionCheckOperation::Table {
            action: CatalogTableAction::ReadData,
            table: TabularIdentOrUuid::Name {
                namespace: NamespaceIdent::new("a".to_string()),
                table: table.to_string(),
                warehouse_id: f.warehouse_id,
            },
        },
    };
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![check("t1"), check("nowhere")],
        error_on_not_found: true,
    };

    let error = check_internal(f.ctx.clone(), random_request_metadata(), request)
        .await
        .unwrap_err();

    assert_eq!(error.code, 404);
    assert_eq!(
        f.the_record(false).await,
        [
            "requested read_data on t1: no answer",
            "requested read_data on nowhere: no answer",
        ]
    );
}

/// The answer to which actions a caller may take lists each action with its verdict. Nobody
/// decides whether a caller may ask about themselves, so the question has no entry.
#[lakekeeper_storage_postgres::db_test]
async fn an_actions_answer_lists_each_action(pool: PgPool) {
    let f = fixture(pool).await;
    let uri = format!(
        "/management/v1/warehouse/{}/table/{}/actions",
        f.warehouse_id, *f.tabulars["t1"]
    );

    crate::action_introspection::actions(&f.ctx, random_request_metadata(), uri.clone())
        .await
        .unwrap();
    f.fail_policy_in("t1", "Drop");
    crate::action_introspection::actions(&f.ctx, random_request_metadata(), uri)
        .await
        .unwrap();

    let actions = [
        ("drop", "Drop"),
        ("write_data", "WriteData"),
        ("read_data", "ReadData"),
        ("get_metadata", "GetMetadata"),
        ("commit", "Commit"),
        ("rename", "Rename"),
        ("move", "Move"),
        ("include_in_list", "IncludeInList"),
        ("undrop", "Undrop"),
        ("get_tasks", "GetTasks"),
        ("get_health", "GetHealth"),
        ("control_tasks", "ControlTasks"),
        ("set_protection", "SetProtection"),
        ("manage_tags", "ManageTags"),
        ("read_grants", "ReadGrants"),
    ];
    let answered: Vec<_> = actions
        .iter()
        .map(|(name, policy)| format!("response {name} on t1: yes by [t1 {policy}]"))
        .collect();
    let mut with_a_failed_policy = answered.clone();
    with_a_failed_policy[0].push_str(" failed [t1 Drop]");
    assert_eq!(f.records(2, 0).await, [answered, with_a_failed_policy]);
}

/// A user the caller asks about, and who that is in the record.
fn alice() -> UserId {
    UserId::new_unchecked("oidc", "alice")
}

/// Whether a caller may ask about another user is a decision of its own: the record has it
/// once per object, before the answers, with its policies and also when it is a yes. The
/// answers are the other user's.
#[lakekeeper_storage_postgres::db_test]
async fn an_actions_answer_about_another_user_lists_the_right_to_ask(pool: PgPool) {
    let f = fixture(pool).await;
    f.fail_policy_in("t1", "ReadGrants");
    let uri = |table: &str| {
        format!(
            "/management/v1/warehouse/{}/table/{}/actions?principalUser={}",
            f.warehouse_id,
            *f.tabulars[table],
            alice()
        )
    };

    crate::action_introspection::actions(&f.ctx, random_request_metadata(), uri("t1"))
        .await
        .unwrap();
    f.authz.block_action("table:ReadGrants");
    let refused =
        crate::action_introspection::actions(&f.ctx, random_request_metadata(), uri("t1"))
            .await
            .unwrap_err();

    let records = f.records(1, 1).await;
    assert_eq!(
        records[0][..2],
        [
            "requested introspect_permissions on t1: yes for alice by [t1 ReadGrants] \
             failed [t1 ReadGrants]",
            "response drop on t1: yes for alice by [t1 Drop]",
        ]
    );
    // The 15 actions on a table and the right to ask.
    assert_eq!(records[0].len(), 16);
    assert_eq!(refused.0.as_u16(), 403);
    assert_eq!(
        records[1],
        [
            "requested introspect_permissions on t1: no for alice by [t1 ReadGrants] failed [t1 ReadGrants]"
        ]
    );
}

/// A refused question about another user ends the batch. The record still has the answer to the
/// caller's own check, with the policy that failed in it.
#[lakekeeper_storage_postgres::db_test]
async fn a_failed_batch_check_keeps_the_answers_it_has(pool: PgPool) {
    let f = fixture(pool).await;
    f.fail_policy_in("t1", "ReadData");
    f.authz.block_action("table:ReadGrants");
    let check = |table: &str, identity| CatalogActionCheckItem {
        id: None,
        identity,
        operation: CatalogActionCheckOperation::Table {
            action: CatalogTableAction::ReadData,
            table: TabularIdentOrUuid::Name {
                namespace: NamespaceIdent::new("a".to_string()),
                table: table.to_string(),
                warehouse_id: f.warehouse_id,
            },
        },
    };
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![
            check("t2", Some(UserOrRole::User(alice()))),
            check("t1", None),
        ],
        error_on_not_found: false,
    };

    let refused = check_internal(f.ctx.clone(), random_request_metadata(), request)
        .await
        .unwrap_err();

    assert_eq!(refused.r#type, "CannotInspectPermissions");
    assert_eq!(
        f.records(0, 1).await,
        [[
            "requested read_data on t2: no answer for alice",
            "requested read_data on t1: yes by [t1 ReadData] failed [t1 ReadData]",
            "required introspect_permissions on t2: no for alice by [t2 ReadGrants]",
        ]]
    );
}

/// A batch check about another user lists the right to ask once per object, however many checks
/// name the object. Without the right on one of them the request is refused, and no check has a
/// verdict.
#[lakekeeper_storage_postgres::db_test]
async fn a_batch_check_about_another_user_lists_the_right_to_ask(pool: PgPool) {
    let f = fixture(pool).await;
    f.fail_policy_in("t2", "ReadGrants");
    let check = |table: &str, action| CatalogActionCheckItem {
        id: None,
        identity: Some(UserOrRole::User(alice())),
        operation: CatalogActionCheckOperation::Table {
            action,
            table: TabularIdentOrUuid::Name {
                namespace: NamespaceIdent::new("a".to_string()),
                table: table.to_string(),
                warehouse_id: f.warehouse_id,
            },
        },
    };
    let request = || CatalogActionsBatchCheckRequest {
        checks: vec![
            check("t2", CatalogTableAction::ReadData),
            check("t1", CatalogTableAction::ReadData),
            check(
                "t2",
                CatalogTableAction::Drop {
                    purge: false,
                    force: false,
                },
            ),
        ],
        error_on_not_found: false,
    };

    let answer = check_internal(f.ctx.clone(), random_request_metadata(), request())
        .await
        .unwrap();
    f.authz.block_action("table:ReadGrants");
    let refused = check_internal(f.ctx.clone(), random_request_metadata(), request())
        .await
        .unwrap_err();

    let answers: Vec<_> = answer.results.iter().map(|result| result.allowed).collect();
    assert_eq!(answers, [true, true, true]);
    assert_eq!(
        (refused.code, refused.r#type.as_str()),
        (403, "CannotInspectPermissions")
    );
    assert_eq!(
        f.records(1, 1).await,
        [
            [
                "requested read_data on t2: yes for alice by [t2 ReadData]",
                "requested read_data on t1: yes for alice by [t1 ReadData]",
                "requested drop on t2: yes for alice by [t2 Drop]",
                "required introspect_permissions on t2: yes for alice by [t2 ReadGrants] \
                 failed [t2 ReadGrants]",
                "required introspect_permissions on t1: yes for alice by [t1 ReadGrants]",
            ],
            [
                "requested read_data on t2: no answer for alice",
                "requested read_data on t1: no answer for alice",
                "requested drop on t2: no answer for alice",
                "required introspect_permissions on t2: no for alice by [t2 ReadGrants] failed [t2 ReadGrants]",
                "required introspect_permissions on t1: no for alice by [t1 ReadGrants]",
            ],
        ]
    );
}
