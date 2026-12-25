use chrono::{DateTime, Utc};
use lakekeeper::{
    api::management::v1::warehouse::TabularDeleteProfile, service::authz::AllowAllAuthorizer,
};
use sqlx::{PgPool, Postgres, pool::PoolConnection};
use uuid::Uuid;

async fn setup_warehouse(pool: &PgPool) -> Uuid {
    let (_ctx, warehouse) = crate::tests::setup(
        pool.clone(),
        crate::tests::memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    *warehouse.warehouse_id
}

async fn raw_sql_connection(pool: &PgPool) -> PoolConnection<Postgres> {
    let mut conn = pool.acquire().await.unwrap();
    // The test schema's raw writes stand in for catalog operations, which record cache changes.
    sqlx::query("SET lakekeeper_test.unrecorded_write = 'on'")
        .execute(&mut *conn)
        .await
        .unwrap();
    conn
}

fn assert_constraint(err: &sqlx::Error, expected: &str) {
    let db_err = err
        .as_database_error()
        .unwrap_or_else(|| panic!("expected a database error, got: {err:?}"));
    assert_eq!(
        db_err.constraint(),
        Some(expected),
        "unexpected constraint in error: {err}"
    );
}

fn assert_check_violation(err: &sqlx::Error, expected_constraint: &str) {
    let db_err = err
        .as_database_error()
        .unwrap_or_else(|| panic!("expected a database error, got: {err:?}"));
    assert_eq!(
        db_err.code().as_deref(),
        Some("23514"),
        "unexpected SQLSTATE in error: {err}"
    );
    assert_eq!(
        db_err.constraint(),
        Some(expected_constraint),
        "unexpected constraint in error: {err}"
    );
}

#[sqlx::test(migrations = false)]
async fn test_namespace_deletion_batch_schema_constraints_and_partial_unique_index(pool: PgPool) {
    let warehouse_id = setup_warehouse(&pool).await;
    let mut conn = raw_sql_connection(&pool).await;

    // 1. Insert a live namespace ('dup').
    let first_namespace_id: Uuid = sqlx::query_scalar(
        "INSERT INTO namespace (warehouse_id, namespace_name, namespace_properties) \
         VALUES ($1, ARRAY['dup'], '{}'::jsonb) RETURNING namespace_id",
    )
    .bind(warehouse_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();

    // 2. A second live namespace with the same path is rejected by the partial unique index.
    let err = sqlx::query(
        "INSERT INTO namespace (warehouse_id, namespace_name, namespace_properties) \
         VALUES ($1, ARRAY['dup'], '{}'::jsonb)",
    )
    .bind(warehouse_id)
    .execute(&mut *conn)
    .await
    .unwrap_err();
    assert_constraint(&err, "namespace_live_name_uq");

    // 3. Insert a namespace deletion batch.
    let (batch_id, batch_deleted_at): (Uuid, DateTime<Utc>) = sqlx::query_as(
        "INSERT INTO namespace_deletion_batch \
             (warehouse_id, root_namespace_id, purge, deleted_at, expires_at) \
         VALUES ($1, $2, false, now(), now() + interval '5 minutes') \
         RETURNING batch_id, deleted_at",
    )
    .bind(warehouse_id)
    .bind(Uuid::new_v4())
    .fetch_one(&mut *conn)
    .await
    .unwrap();

    // 4. Marking the first namespace deleted frees its name for a new live namespace.
    let updated = sqlx::query(
        "UPDATE namespace SET deleted_at = $1, deletion_batch_id = $2 \
         WHERE namespace_id = $3",
    )
    .bind(batch_deleted_at)
    .bind(batch_id)
    .bind(first_namespace_id)
    .execute(&mut *conn)
    .await
    .unwrap();
    assert_eq!(updated.rows_affected(), 1);

    let second_namespace_id: Uuid = sqlx::query_scalar(
        "INSERT INTO namespace (warehouse_id, namespace_name, namespace_properties) \
         VALUES ($1, ARRAY['dup'], '{}'::jsonb) RETURNING namespace_id",
    )
    .bind(warehouse_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_ne!(first_namespace_id, second_namespace_id);

    // 5. Deletion columns must be set together.
    let err = sqlx::query("UPDATE namespace SET deleted_at = $1 WHERE namespace_id = $2")
        .bind(batch_deleted_at)
        .bind(second_namespace_id)
        .execute(&mut *conn)
        .await
        .unwrap_err();
    assert_constraint(&err, "namespace_deleted_state_ck");

    let err = sqlx::query("UPDATE namespace SET deletion_batch_id = $1 WHERE namespace_id = $2")
        .bind(batch_id)
        .bind(second_namespace_id)
        .execute(&mut *conn)
        .await
        .unwrap_err();
    assert_constraint(&err, "namespace_deleted_state_ck");

    // 6. Batch state and expiration constraints reject invalid batches.
    let err = sqlx::query(
        "INSERT INTO namespace_deletion_batch \
             (warehouse_id, root_namespace_id, deleted_at, expires_at, purge, state) \
         VALUES ($1, $2, now(), now() + interval '5 minutes', false, 'other')",
    )
    .bind(warehouse_id)
    .bind(Uuid::new_v4())
    .execute(&mut *conn)
    .await
    .unwrap_err();
    assert_check_violation(&err, "namespace_deletion_batch_state_check");

    let err = sqlx::query(
        "INSERT INTO namespace_deletion_batch \
             (warehouse_id, root_namespace_id, deleted_at, expires_at, purge) \
         VALUES ($1, $2, now(), now() - interval '1 minute', false)",
    )
    .bind(warehouse_id)
    .bind(Uuid::new_v4())
    .execute(&mut *conn)
    .await
    .unwrap_err();
    assert_check_violation(&err, "namespace_deletion_batch_check");

    // 7. Batched tabulars must be deleted rows.
    let definition: String = sqlx::query_scalar(
        "SELECT pg_get_constraintdef(oid) FROM pg_constraint \
         WHERE conrelid = 'tabular'::regclass \
           AND connamespace = current_schema()::regnamespace \
           AND conname = 'tabular_batch_is_deleted_ck'",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert!(
        definition.contains("(deletion_batch_id IS NULL) OR (deleted_at IS NOT NULL)"),
        "unexpected tabular_batch_is_deleted_ck definition: {definition}"
    );
}

#[sqlx::test(migrations = false)]
async fn test_namespace_deletion_trigger_bumps_version_on_deletion_columns(pool: PgPool) {
    let warehouse_id = setup_warehouse(&pool).await;
    let mut conn = raw_sql_connection(&pool).await;

    let (namespace_id, initial_version, initial_updated_at): (Uuid, i64, DateTime<Utc>) =
        sqlx::query_as(
            "INSERT INTO namespace \
                 (warehouse_id, namespace_name, namespace_properties, updated_at) \
             VALUES ($1, ARRAY['dup'], '{}'::jsonb, now() - interval '1 hour') \
             RETURNING namespace_id, version, updated_at",
        )
        .bind(warehouse_id)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(initial_version, 0);

    let (batch_id, batch_deleted_at): (Uuid, DateTime<Utc>) = sqlx::query_as(
        "INSERT INTO namespace_deletion_batch \
             (warehouse_id, root_namespace_id, purge, deleted_at, expires_at) \
         VALUES ($1, $2, false, now(), now() + interval '5 minutes') \
         RETURNING batch_id, deleted_at",
    )
    .bind(warehouse_id)
    .bind(namespace_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();

    let (version, updated_at): (i64, DateTime<Utc>) = sqlx::query_as(
        "UPDATE namespace SET deleted_at = $1, deletion_batch_id = $2 \
         WHERE namespace_id = $3 \
         RETURNING version, updated_at",
    )
    .bind(batch_deleted_at)
    .bind(batch_id)
    .bind(namespace_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(version, 1);
    assert!(
        updated_at > initial_updated_at,
        "deletion update must bump updated_at: before={initial_updated_at}, after={updated_at}"
    );

    let (version, cleared_updated_at): (i64, DateTime<Utc>) = sqlx::query_as(
        "UPDATE namespace SET deleted_at = NULL, deletion_batch_id = NULL \
         WHERE namespace_id = $1 \
         RETURNING version, updated_at",
    )
    .bind(namespace_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(version, 2);
    assert!(
        cleared_updated_at > updated_at,
        "restore update must bump updated_at: before={updated_at}, after={cleared_updated_at}"
    );
}

async fn insert_task_row(
    conn: &mut PoolConnection<Postgres>,
    task_id: Uuid,
    project_id: &str,
    warehouse_id: Option<Uuid>,
    entity_type: &str,
    entity_id: Option<Uuid>,
    entity_name: Option<Vec<String>>,
) -> Result<sqlx::postgres::PgQueryResult, sqlx::Error> {
    sqlx::query(
        "INSERT INTO task (task_id, project_id, warehouse_id, entity_type, entity_id, \
             entity_name, queue_name, status, scheduled_for, task_data) \
         VALUES ($1, $2, $3, $4::entity_type, $5, $6, 'namespace_expiration', 'scheduled', \
             now(), '{}'::jsonb)",
    )
    .bind(task_id)
    .bind(project_id)
    .bind(warehouse_id)
    .bind(entity_type)
    .bind(entity_id)
    .bind(entity_name)
    .execute(&mut **conn)
    .await
}

async fn insert_task_log_row(
    conn: &mut PoolConnection<Postgres>,
    task_id: Uuid,
    project_id: &str,
    warehouse_id: Option<Uuid>,
    entity_type: &str,
    entity_id: Option<Uuid>,
    entity_name: Option<Vec<String>>,
) -> Result<sqlx::postgres::PgQueryResult, sqlx::Error> {
    sqlx::query(
        "INSERT INTO task_log (task_id, attempt, project_id, warehouse_id, queue_name, \
             task_data, status, entity_id, entity_type, entity_name, attempt_scheduled_for, \
             task_created_at) \
         VALUES ($1, 1, $2, $3, 'namespace_expiration', '{}'::jsonb, 'success', $4, \
             $5::entity_type, $6, now(), now())",
    )
    .bind(task_id)
    .bind(project_id)
    .bind(warehouse_id)
    .bind(entity_id)
    .bind(entity_type)
    .bind(entity_name)
    .execute(&mut **conn)
    .await
}

#[sqlx::test(migrations = false)]
async fn test_task_entity_type_and_checks_accept_namespace_deletion_batch(pool: PgPool) {
    let warehouse_id = setup_warehouse(&pool).await;
    let mut conn = raw_sql_connection(&pool).await;
    let project_id: String =
        sqlx::query_scalar("SELECT project_id FROM warehouse WHERE warehouse_id = $1")
            .bind(warehouse_id)
            .fetch_one(&mut *conn)
            .await
            .unwrap();

    let entity_type_text: String =
        sqlx::query_scalar("SELECT 'namespace-deletion-batch'::entity_type::text")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(entity_type_text, "namespace-deletion-batch");

    // A batch task carries warehouse, entity_id and no entity_name.
    insert_task_row(
        &mut conn,
        Uuid::new_v4(),
        &project_id,
        Some(warehouse_id),
        "namespace-deletion-batch",
        Some(Uuid::new_v4()),
        None,
    )
    .await
    .unwrap();

    let err = insert_task_row(
        &mut conn,
        Uuid::new_v4(),
        &project_id,
        Some(warehouse_id),
        "namespace-deletion-batch",
        Some(Uuid::new_v4()),
        Some(vec!["x".to_string()]),
    )
    .await
    .unwrap_err();
    assert_check_violation(&err, "task_entity_check");

    let err = insert_task_row(
        &mut conn,
        Uuid::new_v4(),
        &project_id,
        Some(warehouse_id),
        "namespace-deletion-batch",
        None,
        None,
    )
    .await
    .unwrap_err();
    assert_check_violation(&err, "task_entity_check");

    let err = insert_task_row(
        &mut conn,
        Uuid::new_v4(),
        &project_id,
        None,
        "namespace-deletion-batch",
        Some(Uuid::new_v4()),
        None,
    )
    .await
    .unwrap_err();
    assert_check_violation(&err, "task_warehouse_id_check");

    let err = insert_task_row(
        &mut conn,
        Uuid::new_v4(),
        &project_id,
        Some(warehouse_id),
        "table",
        Some(Uuid::new_v4()),
        None,
    )
    .await
    .unwrap_err();
    assert_check_violation(&err, "task_entity_check");

    // A project task may carry its schedule id in entity_id, but still has no entity_name.
    insert_task_row(
        &mut conn,
        Uuid::new_v4(),
        &project_id,
        None,
        "project",
        Some(Uuid::new_v4()),
        None,
    )
    .await
    .unwrap();

    insert_task_log_row(
        &mut conn,
        Uuid::new_v4(),
        &project_id,
        Some(warehouse_id),
        "namespace-deletion-batch",
        Some(Uuid::new_v4()),
        None,
    )
    .await
    .unwrap();

    let err = insert_task_log_row(
        &mut conn,
        Uuid::new_v4(),
        &project_id,
        Some(warehouse_id),
        "namespace-deletion-batch",
        Some(Uuid::new_v4()),
        Some(vec!["x".to_string()]),
    )
    .await
    .unwrap_err();
    assert_check_violation(&err, "task_log_entity_check");

    let err = insert_task_log_row(
        &mut conn,
        Uuid::new_v4(),
        &project_id,
        Some(warehouse_id),
        "namespace-deletion-batch",
        None,
        None,
    )
    .await
    .unwrap_err();
    assert_check_violation(&err, "task_log_entity_check");

    let err = insert_task_log_row(
        &mut conn,
        Uuid::new_v4(),
        &project_id,
        None,
        "namespace-deletion-batch",
        Some(Uuid::new_v4()),
        None,
    )
    .await
    .unwrap_err();
    assert_check_violation(&err, "task_log_warehouse_id_check");

    let err = insert_task_log_row(
        &mut conn,
        Uuid::new_v4(),
        &project_id,
        Some(warehouse_id),
        "table",
        Some(Uuid::new_v4()),
        None,
    )
    .await
    .unwrap_err();
    assert_check_violation(&err, "task_log_entity_check");

    insert_task_log_row(
        &mut conn,
        Uuid::new_v4(),
        &project_id,
        None,
        "project",
        Some(Uuid::new_v4()),
        None,
    )
    .await
    .unwrap();

    let api_endpoint_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_enum WHERE enumtypid = 'api_endpoints'::regtype",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(api_endpoint_count, 189);
}
