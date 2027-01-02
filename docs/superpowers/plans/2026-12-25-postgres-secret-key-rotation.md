# Postgres SecretStore Key Rotation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let operators change `LAKEKEEPER__PG_ENCRYPTION_KEY` for the Postgres secret backend without re-entering warehouse credentials: decrypt secrets with the current key or one previous key, always encrypt new secrets with the current key, and re-encrypt previous-key rows automatically on startup.

**Architecture:** Add an optional normalized `pg_encryption_key_previous` to the Postgres config. Store both keys on `SecretsState` (injected through a crate-internal constructor for tests) and have reads try the current key and retry with the previous key when pgcrypto rejects decryption. Add a `SecretsState` method that takes the existing Postgres advisory lock, scans `secret` rows one autocommit statement at a time, re-encrypts rows that decrypt with the previous key, and logs unreadable rows. Register that pass once as a background service from `lakekeeper-bin` on startup.

**Tech Stack:** Rust, figment 0.10, sqlx 0.9 (Postgres + pgcrypto `pgp_sym_encrypt`/`pgp_sym_decrypt`), tokio, anyhow/thiserror, tracing, cargo-nextest, just.

**Spec:** `docs/superpowers/specs/2026-12-25-postgres-secret-key-rotation-design.md` (issue [lakekeeper/lakekeeper#218](https://github.com/lakekeeper/lakekeeper/issues/218))

## Global Constraints

- Config: add optional `pg_encryption_key_previous` to `DynAppConfig`, read from `LAKEKEEPER__PG_ENCRYPTION_KEY_PREVIOUS` through the existing figment setup (prefixes `ICEBERG_REST__`/`LAKEKEEPER__`, test prefix `LAKEKEEPER_TEST__`, `.split("__")`). Unset or empty means no previous key.
- Encryption: secrets always use `'cipher-algo=aes256'`; new and updated secrets always use the current `LAKEKEEPER__PG_ENCRYPTION_KEY`. Reads decrypt with the current key and retry with the previous key only when decryption with the current key fails and a previous key is configured; a missing secret still returns `Ok(None)`.
- Re-encryption: a Postgres-specific pass on `SecretsState` runs once at server startup as a background service registered by `lakekeeper-bin`, serialized by a Postgres advisory lock. It skips rows that decrypt with the current key, re-encrypts rows that decrypt with the previous key, logs a warning and skips rows that decrypt with neither, and logs the number of rows re-encrypted. It is idempotent across repeats and safe with concurrent creates and deletes.
- No database schema migration, no change to the `SecretStore` trait, no cache invalidation (`SECRETS_CACHE` in `crates/lakekeeper/src/service/secrets.rs` is keyed by `SecretId` and holds decrypted secrets, which stay valid when only ciphertext changes), no CLI command or admin route, no key version column, no chain of more than one previous key, no KV2 behavior change.
- Repo rules: `thiserror` for error types, `tracing` for logging, workspace dependencies only, `pub` items of `lakekeeper-storage-postgres` are downstream API (additions are allowed; keep `SecretsState::from_pools(read_pool, write_pool)` and `SecretStore` signatures intact), comments describe current behavior (no "previously"/"no longer" or plan labels), unqualified SQL table names, default isolation level, never open a pool connection inside an active transaction. Never log encryption keys or secret plaintext.
- SQL and tests: Postgres tests use `#[lakekeeper_storage_postgres::db_test]` (needs `DATABASE_URL` pointing at a Postgres 15+ server, see `CONTRIBUTING.md`; the test database is copied from a migrated template). New or changed `sqlx::query*!` macros need `just sqlx-prepare` with `DATABASE_URL` set to a database with the migrations applied, and the resulting `.sqlx/` entries must be committed. Do not use `CONFIG` inside tests to switch keys because `CONFIG` is a process-wide `LazyLock`.
- Verification: run `cargo test` for red steps; `cargo test -p lakekeeper-storage-postgres config::tests` (no database needed) and `cargo test -p lakekeeper-storage-postgres secrets::tests` (database needed); `cargo clippy -p <crate> --all-targets --all-features -- -D warnings` per task; the final task runs `just check-clippy` (it covers the feature combinations; do not substitute plain `cargo clippy`), `just check-format` and `just check-cargo-sort`. Never skip or disable tests. Commit each task with a Conventional Commit message. Run `just graph` after code changes and include `graphify-out/graph.json` in the commit if it changed.
- Docs: follow `AGENTS.md` Docs rules: operator-first plain full sentences, one line per paragraph with no hard wrapping, 4-space indentation for nested lists, no protocol detail, verify claims against the merged code.

## Review Focus

- A row written with the previous key after the pass finished (a replica still on the old key during rollout): reads through the previous key succeed, and the next startup pass re-encrypts it; repeated passes stay idempotent. Test: `test_reencrypt_converts_row_written_with_previous_key_after_pass` (Task 3).
- Empty `LAKEKEEPER__PG_ENCRYPTION_KEY_PREVIOUS` (for example an empty Helm secret value): config normalizes it to `None`, `SecretsState::from_pools_with_keys` normalizes it to `None`, and the pass returns zero counts and leaves rows unchanged. Tests: `test_pg_encryption_key_previous_empty_is_none` (Task 1), `test_empty_previous_key_is_unset` (Task 2), `test_reencrypt_without_previous_key_does_nothing` (Task 3).
- Previous key equal to current key: reads succeed on the first attempt, and the pass returns zero counts and leaves rows unchanged. Tests: `test_read_secret_with_previous_key_equal_to_current_key` (Task 2), `test_reencrypt_with_previous_key_equal_to_current_key_does_nothing` (Task 3).
- Rows created with the current key while the pass runs: they stay untouched (`updated_at` stays `NULL`) and the pass still converts all previous-key rows it scans. Test: `test_reencrypt_preserves_rows_created_concurrently_with_current_key` (Task 3).
- A pgcrypto decrypt failure (`Wrong key or corrupt data`) aborts an open transaction: every read attempt and every per-row pass statement runs as a standalone statement on the pool, so the read fallback retry succeeds and the pass continues after rows it cannot decrypt. A row unreadable with both keys returns `SecretFetchError` on reads and is logged and counted by the pass. Tests: `test_read_secret_with_previous_key_fallback`, `test_read_secret_with_unknown_key_returns_fetch_error` (Task 2), `test_reencrypt_skips_and_counts_unreadable_rows` (Task 3).
- Encryption keys containing SQL special characters (`'`, `\`, `;`): keys are bound parameters in create, read fallback and the re-encryption pass, and never appear in SQL text or logs. Tests: `test_secret_keys_with_sql_special_characters_round_trip`, `test_secrets_state_debug_redacts_encryption_keys` (Task 2), `test_reencrypt_binds_keys_with_sql_special_characters` (Task 3).

## Files

- Modify: `crates/lakekeeper-storage-postgres/src/config.rs` — `pg_encryption_key_previous` field, empty-to-`None` deserialization, config tests.
- Modify: `crates/lakekeeper-storage-postgres/src/secrets.rs` — key fields on `SecretsState`, read fallback, re-encryption pass and tests.
- Modify: `crates/lakekeeper-storage-postgres/src/lib.rs` — re-export `ReencryptReport`.
- Create: `.sqlx/query-*.json` — offline metadata for the new re-encryption queries.
- Modify: `crates/lakekeeper-bin/src/serve.rs` — startup background service wiring and test.
- Modify: `docs/docs/configuration.md`, `docs/docs/production.md` — configuration row and rotation procedure.
- Update: `graphify-out/graph.json` via `just graph`.

---

### Task 1: Add the previous Postgres encryption key to config

**Files:**
- Modify: `crates/lakekeeper-storage-postgres/src/config.rs`
- Test: `crates/lakekeeper-storage-postgres/src/config.rs` (`mod tests`)

**Interfaces:**
- Consumes: existing `DynAppConfig` (`#[derive(Clone, Deserialize, Serialize, Debug)]`, `Default`, `get_config()`), existing figment setup with `figment::providers::Env::prefixed(prefix).split("__")`, `figment::Jail` tests.
- Produces:
  - `pub pg_encryption_key_previous: Option<String>` on `DynAppConfig`, placed after `pg_encryption_key`, with `#[serde(default, deserialize_with = "deserialize_non_empty_previous_key")]` and a doc comment saying it is the previous key accepted for decrypting stored secrets and that unset or empty disables it.
  - Private `fn deserialize_non_empty_previous_key<'de, D>(deserializer: D) -> Result<Option<String>, D::Error> where D: Deserializer<'de>` returning `Option::<String>::deserialize(deserializer)?.filter(|key| !key.is_empty())`.
  - `DynAppConfig::default().pg_encryption_key_previous == None`.

- [ ] **Step 1: Write failing config tests in `config.rs` `mod tests`**

Add these three tests (each with the same `result_large_err` allow used by the existing `Jail` tests):

```rust
#[test]
#[allow(clippy::result_large_err)] // figment::Error is wide; not worth boxing in test setup.
fn test_pg_encryption_key_previous_from_env() {
    figment::Jail::expect_with(|jail| {
        jail.set_env("LAKEKEEPER_TEST__PG_ENCRYPTION_KEY", "new-key");
        jail.set_env("LAKEKEEPER_TEST__PG_ENCRYPTION_KEY_PREVIOUS", "old-key");
        let config = get_config();
        assert_eq!(config.pg_encryption_key, "new-key");
        assert_eq!(config.pg_encryption_key_previous.as_deref(), Some("old-key"));
        Ok(())
    });
}

#[test]
#[allow(clippy::result_large_err)] // figment::Error is wide; not worth boxing in test setup.
fn test_pg_encryption_key_previous_unset_is_none() {
    figment::Jail::expect_with(|jail| {
        assert_eq!(get_config().pg_encryption_key_previous, None);
        Ok(())
    });
}

#[test]
#[allow(clippy::result_large_err)] // figment::Error is wide; not worth boxing in test setup.
fn test_pg_encryption_key_previous_empty_is_none() {
    figment::Jail::expect_with(|jail| {
        jail.set_env("LAKEKEEPER_TEST__PG_ENCRYPTION_KEY_PREVIOUS", "");
        assert_eq!(get_config().pg_encryption_key_previous, None);
        Ok(())
    });
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test -p lakekeeper-storage-postgres config::tests::test_pg_encryption_key_previous`
Expected: compile error: `DynAppConfig` has no field named `pg_encryption_key_previous`.

- [ ] **Step 3: Implement the config field and deserializer**

In `config.rs`, add the field and `deserialize_non_empty_previous_key` from `Interfaces`, and add `pg_encryption_key_previous: None` to `DynAppConfig::default()`. Do not trim the key value; only an empty string disables the previous key. The existing `ICEBERG_REST__` prefix reaches the same field through the loop in `get_config()`.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test -p lakekeeper-storage-postgres config::tests::test_pg_encryption_key_previous`
Expected: all three tests PASS (and the existing config tests still pass in `config::tests`).

- [ ] **Step 5: Format, lint, update graph, commit**

Run:
```bash
cargo fmt --all
cargo clippy -p lakekeeper-storage-postgres --all-targets --all-features -- -D warnings
just graph
git add crates/lakekeeper-storage-postgres/src/config.rs graphify-out/graph.json
git commit -m "feat(storage): accept previous postgres encryption key from config"
```
Expected: formatter and clippy exit 0. Omit `graphify-out/graph.json` from the commit if `just graph` did not change it.

---

### Task 2: Decrypt with the current key and fall back to the previous key

**Files:**
- Modify: `crates/lakekeeper-storage-postgres/src/secrets.rs`
- Test: `crates/lakekeeper-storage-postgres/src/secrets.rs` (`mod tests`)

**Interfaces:**
- Consumes: Task 1 `pg_encryption_key_previous: Option<String>`; existing `ReadWrite`, `crate::config::CONFIG` (`LazyLock<DynAppConfig>`), `SecretStore` trait methods `get_secret_by_id_impl`, `create_secret_impl`, `delete_secret_impl`, `SecretId`, `Secret`, `ErrorModel`.
- Produces in `secrets.rs`:
  - `SecretsState { read_write: ReadWrite, current_key: String, previous_key: Option<String> }` deriving `Clone` with a manual `impl std::fmt::Debug for SecretsState` that prints `read_write`, `current_key: "<REDACTED>"`, and `previous_key` as `Option<"<REDACTED>">` without exposing either key.
  - `pub fn from_pools(read_pool: PgPool, write_pool: PgPool) -> Self` (signature unchanged) delegating with `CONFIG.pg_encryption_key.clone()` and `CONFIG.pg_encryption_key_previous.clone()`.
  - `pub(crate) fn from_pools_with_keys(read_pool: PgPool, write_pool: PgPool, current_key: String, previous_key: Option<String>) -> Self`; it stores `previous_key.filter(|key| !key.is_empty())`.
  - Module-level `struct SecretRow { secret: Option<String>, created_at: chrono::DateTime<chrono::Utc>, updated_at: Option<chrono::DateTime<chrono::Utc>> }`.
  - `async fn fetch_secret_row(pool: &PgPool, secret_id: SecretId, encryption_key: &str) -> Result<Option<SecretRow>, sqlx::Error>` using the same `sqlx::query_as!` SQL text as today (`SELECT pgp_sym_decrypt(secret, $2, 'cipher-algo=aes256') as secret, created_at, updated_at FROM secret WHERE secret_id = $1`) bound to `secret_id.as_uuid()` and `encryption_key`.
  - `fn secret_fetch_error(secret_id: SecretId, error: sqlx::Error) -> ErrorModel` with `code(500)`, `message("Error fetching secret")`, `r#type("SecretFetchError")`, and `stack(vec![format!("secret_id: {secret_id}"), error.to_string()])` as today.
  - `get_secret_by_id_impl` fetches with `&self.current_key`; on `Err(sqlx::Error::Database(_))` with a previous key, retries once with the previous key; maps the final `sqlx::Error` with `secret_fetch_error`. Non-database errors map without retrying, and a missing row was already `Ok(None)` from the first attempt.
  - `create_secret_impl` binds `self.current_key` to the existing `INSERT ... pgp_sym_encrypt($1, $2, 'cipher-algo=aes256') ... RETURNING secret_id` query; its SQL and JSON serialization are unchanged.
  - Test helpers in `mod tests`: `fn test_credential() -> StorageCredential` returning the existing S3 access-key credential, and `fn secrets_state(pool: &sqlx::PgPool, current: &str, previous: Option<&str>) -> SecretsState` calling `from_pools_with_keys`.

- [ ] **Step 1: Write failing tests in `secrets.rs` `mod tests`**

Add the two helpers above and these tests (the helpers are reused by Task 3 tests):

```rust
fn test_credential() -> StorageCredential {
    S3Credential::AccessKey(S3AccessKeyCredential {
        access_key_id: "my access key".to_string(),
        secret_access_key: "my secret key".to_string(),
        external_id: None,
    })
    .into()
}

fn secrets_state(pool: &sqlx::PgPool, current: &str, previous: Option<&str>) -> SecretsState {
    SecretsState::from_pools_with_keys(
        pool.clone(),
        pool.clone(),
        current.to_string(),
        previous.map(str::to_string),
    )
}

#[lakekeeper_storage_postgres::db_test]
async fn test_read_secret_with_previous_key_fallback(pool: sqlx::PgPool) {
    let credential = test_credential();
    let old_state = secrets_state(&pool, "old-key", None);
    let secret_id = old_state.create_secret_impl(credential.clone()).await.unwrap();
    let new_state = secrets_state(&pool, "new-key", Some("old-key"));

    let read = new_state
        .get_secret_by_id_impl::<StorageCredential>(secret_id)
        .await
        .unwrap()
        .expect("secret is readable with the previous key");
    assert_eq!(read.secret_id, secret_id);
    assert_eq!(read.secret, credential);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_read_missing_secret_with_previous_key_returns_none(pool: sqlx::PgPool) {
    let state = secrets_state(&pool, "new-key", Some("old-key"));
    let missing = SecretId::from(uuid::Uuid::new_v4());
    let read = state
        .get_secret_by_id_impl::<StorageCredential>(missing)
        .await
        .unwrap();
    assert!(read.is_none());
}

#[lakekeeper_storage_postgres::db_test]
async fn test_read_secret_with_current_key_ignores_invalid_previous_key(pool: sqlx::PgPool) {
    let credential = test_credential();
    let state = secrets_state(&pool, "new-key", Some("wrong-key"));
    let id = state.create_secret_impl(credential.clone()).await.unwrap();
    let read = state
        .get_secret_by_id_impl::<StorageCredential>(id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.secret, credential);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_read_secret_with_previous_key_equal_to_current_key(pool: sqlx::PgPool) {
    let credential = test_credential();
    let state = secrets_state(&pool, "same-key", Some("same-key"));
    let id = state.create_secret_impl(credential.clone()).await.unwrap();
    let read = state
        .get_secret_by_id_impl::<StorageCredential>(id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.secret, credential);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_read_secret_with_unknown_key_returns_fetch_error(pool: sqlx::PgPool) {
    let other_state = secrets_state(&pool, "third-key", None);
    let id = other_state.create_secret_impl(test_credential()).await.unwrap();
    let reader = secrets_state(&pool, "new-key", Some("old-key"));
    let error = reader
        .get_secret_by_id_impl::<StorageCredential>(id)
        .await
        .unwrap_err();
    assert_eq!(error.r#type, "SecretFetchError");
    assert_eq!(error.message, "Error fetching secret");
    assert_eq!(error.code, 500);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_empty_previous_key_is_unset(pool: sqlx::PgPool) {
    let credential = test_credential();
    let state = secrets_state(&pool, "new-key", Some(""));
    assert_eq!(state.previous_key, None);
    let current_id = state.create_secret_impl(credential.clone()).await.unwrap();
    let read = state
        .get_secret_by_id_impl::<StorageCredential>(current_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.secret, credential);

    let old_state = secrets_state(&pool, "old-key", None);
    let old_id = old_state.create_secret_impl(credential).await.unwrap();
    let error = state
        .get_secret_by_id_impl::<StorageCredential>(old_id)
        .await
        .unwrap_err();
    assert_eq!(error.r#type, "SecretFetchError");
}

#[lakekeeper_storage_postgres::db_test]
async fn test_secret_keys_with_sql_special_characters_round_trip(pool: sqlx::PgPool) {
    let old_key = "old'key\\; --";
    let new_key = "new'key\\; --";
    let credential = test_credential();
    let old_state = secrets_state(&pool, old_key, None);
    let old_id = old_state.create_secret_impl(credential.clone()).await.unwrap();
    let new_state = secrets_state(&pool, new_key, Some(old_key));
    let read = new_state
        .get_secret_by_id_impl::<StorageCredential>(old_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.secret, credential);
    let new_id = new_state.create_secret_impl(credential.clone()).await.unwrap();
    let read = new_state
        .get_secret_by_id_impl::<StorageCredential>(new_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.secret, credential);
}

#[test]
fn test_secrets_state_debug_redacts_encryption_keys() {
    let pool = sqlx::PgPool::connect_lazy("postgres://localhost/unused").unwrap();
    let state = SecretsState::from_pools_with_keys(
        pool.clone(),
        pool,
        "secret-current-key".to_string(),
        Some("secret-previous-key".to_string()),
    );
    let debug = format!("{state:?}");
    assert!(debug.contains("current_key: \"<REDACTED>\""));
    assert!(debug.contains("previous_key: Some(\"<REDACTED>\")"));
    assert!(!debug.contains("secret-current-key"));
    assert!(!debug.contains("secret-previous-key"));
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test -p lakekeeper-storage-postgres secrets::tests`
Expected: compile errors for the missing `from_pools_with_keys`, `previous_key`/`current_key` fields, and manual `Debug` expectations.

- [ ] **Step 3: Implement the key fields, read fallback, and create bind**

In `secrets.rs`:
- Add the `SecretsState` fields and manual `Debug` from `Interfaces`. Keep the existing `read_pool()` and `write_pool()` accessors.
- Implement `from_pools` and `from_pools_with_keys`; normalize empty previous keys in the constructor.
- Move the private `SecretRow` struct to module level and extract the existing `query_as!` fetch into `fetch_secret_row` and the existing error builder into `secret_fetch_error`. Keep the SQL string and arguments shaped like the current query; if the SQL text changes, run `just sqlx-prepare` and commit the `.sqlx/` diff.
- Replace the fetch block in `get_secret_by_id_impl` with the fallback: fetch with `&read_pool`, `secret_id`, `&self.current_key`; for `Err(sqlx::Error::Database(_))` with `self.previous_key.as_deref() == Some(previous)`, fetch again with `previous`; map `Err` with `secret_fetch_error(secret_id, error)`. Do not open a transaction: each fetch is a single autocommit statement, so a failed `pgp_sym_decrypt` does not abort a following retry.
- In `create_secret_impl`, use `self.current_key` instead of `CONFIG.pg_encryption_key` in the existing query. Do not touch `delete_secret_impl` or the cache code.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test -p lakekeeper-storage-postgres secrets::tests`
Expected: all existing secret tests and the eight new tests PASS (Postgres running, `DATABASE_URL` set).

- [ ] **Step 5: Format, lint, update graph, commit**

Run:
```bash
cargo fmt --all
cargo clippy -p lakekeeper-storage-postgres --all-targets --all-features -- -D warnings
just graph
git add crates/lakekeeper-storage-postgres/src/secrets.rs .sqlx graphify-out/graph.json
git commit -m "feat(storage): decrypt postgres secrets with the previous key"
```
Expected: formatter and clippy exit 0. Include `.sqlx/` only if it changed; omit `graphify-out/graph.json` if unchanged.

---

### Task 3: Re-encrypt previous-key secrets with an advisory lock

**Files:**
- Modify: `crates/lakekeeper-storage-postgres/src/secrets.rs`
- Modify: `crates/lakekeeper-storage-postgres/src/lib.rs`
- Create: `.sqlx/query-*.json` via `just sqlx-prepare`
- Test: `crates/lakekeeper-storage-postgres/src/secrets.rs` (`mod tests`)

**Interfaces:**
- Consumes: Task 2 `SecretsState`, `from_pools_with_keys`, `secrets_state`, `test_credential`, `create_secret_impl`, `get_secret_by_id_impl`, `crate::CatalogState`, `crate::PostgresAdvisoryLock::try_acquire(state: &CatalogState, key: i64) -> anyhow::Result<Option<PostgresAdvisoryLock>>`; existing `secret` table (`secret_id uuid`, `secret bytea not null`, `updated_at` trigger).
- Produces:
  - In `secrets.rs`: `#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)] pub struct ReencryptReport { pub scanned: u64, pub reencrypted: u64, pub unreadable: u64 }`; `pub use secrets::{ReencryptReport, SecretsState};` in `lib.rs` (replacing `pub use secrets::SecretsState;`).
  - Private `const SECRET_REENCRYPT_LOCK_KEY: i64 = 0x6c6b_7372_6f74_0001;` (ASCII `lksrot` + 1; distinct from `RECONCILE_LOCK_KEY`, `TEST_KEY` and `TEMPLATE_LOCK_KEY`).
  - Private `struct EncryptedSecretRow { secret_id: uuid::Uuid, secret: Vec<u8> }`.
  - Private `async fn decrypt_secret(pool: &PgPool, ciphertext: &[u8], encryption_key: &str) -> Result<String, sqlx::Error>` running:
    ```rust
    sqlx::query_scalar!(
        r#"SELECT pgp_sym_decrypt($1, $2, 'cipher-algo=aes256') AS "plaintext!""#,
        ciphertext,
        encryption_key
    )
    .fetch_one(pool)
    .await
    ```
  - `pub async fn reencrypt_secrets_with_previous_key(&self) -> anyhow::Result<Option<ReencryptReport>>` on `SecretsState`.

- [ ] **Step 1: Write failing tests in `secrets.rs` `mod tests`**

Add these test helpers (runtime queries, no `.sqlx` entries):

```rust
async fn ciphertext(pool: &sqlx::PgPool, secret_id: SecretId) -> Vec<u8> {
    sqlx::query_scalar::<_, Vec<u8>>("SELECT secret FROM secret WHERE secret_id = $1")
        .bind(secret_id.as_uuid())
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn updated_at(
    pool: &sqlx::PgPool,
    secret_id: SecretId,
) -> Option<chrono::DateTime<chrono::Utc>> {
    sqlx::query_scalar::<_, Option<chrono::DateTime<chrono::Utc>>>(
        "SELECT updated_at FROM secret WHERE secret_id = $1",
    )
    .bind(secret_id.as_uuid())
    .fetch_one(pool)
    .await
    .unwrap()
}
```

Add these tests (they reuse `secrets_state` and `test_credential` from Task 2):

```rust
#[lakekeeper_storage_postgres::db_test]
async fn test_reencrypt_converts_previous_key_rows_and_skips_current_key_rows(
    pool: sqlx::PgPool,
) {
    let credential = test_credential();
    let old_state = secrets_state(&pool, "old-key", None);
    let new_state = secrets_state(&pool, "new-key", Some("old-key"));
    let old_id_1 = old_state.create_secret_impl(credential.clone()).await.unwrap();
    let old_id_2 = old_state.create_secret_impl(credential.clone()).await.unwrap();
    let current_id = new_state.create_secret_impl(credential.clone()).await.unwrap();
    let old_before_1 = ciphertext(&pool, old_id_1).await;
    let old_before_2 = ciphertext(&pool, old_id_2).await;
    let current_before = ciphertext(&pool, current_id).await;

    let report = new_state
        .reencrypt_secrets_with_previous_key()
        .await
        .unwrap()
        .unwrap();

    assert_eq!(report, ReencryptReport { scanned: 3, reencrypted: 2, unreadable: 0 });
    assert_ne!(ciphertext(&pool, old_id_1).await, old_before_1);
    assert_ne!(ciphertext(&pool, old_id_2).await, old_before_2);
    assert!(updated_at(&pool, old_id_1).await.is_some());
    assert_eq!(ciphertext(&pool, current_id).await, current_before);
    assert_eq!(updated_at(&pool, current_id).await, None);

    let new_only = secrets_state(&pool, "new-key", None);
    for id in [old_id_1, old_id_2, current_id] {
        let read = new_only
            .get_secret_by_id_impl::<StorageCredential>(id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.secret, credential);
    }

    let after_first = ciphertext(&pool, old_id_1).await;
    let second_report = new_state
        .reencrypt_secrets_with_previous_key()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second_report, ReencryptReport { scanned: 3, reencrypted: 0, unreadable: 0 });
    assert_eq!(ciphertext(&pool, old_id_1).await, after_first);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_reencrypt_returns_none_when_advisory_lock_held(pool: sqlx::PgPool) {
    let old_state = secrets_state(&pool, "old-key", None);
    let new_state = secrets_state(&pool, "new-key", Some("old-key"));
    let id = old_state.create_secret_impl(test_credential()).await.unwrap();
    let before = ciphertext(&pool, id).await;
    let catalog_state = crate::CatalogState::from_pools(pool.clone(), pool.clone());
    let guard =
        crate::PostgresAdvisoryLock::try_acquire(&catalog_state, SECRET_REENCRYPT_LOCK_KEY)
            .await
            .unwrap()
            .expect("test lock must be acquired");

    let result = new_state.reencrypt_secrets_with_previous_key().await.unwrap();

    assert!(result.is_none());
    assert_eq!(ciphertext(&pool, id).await, before);
    drop(guard);
}

#[lakekeeper_storage_postgres::db_test]
#[cfg_attr(test, tracing_test::traced_test)]
async fn test_reencrypt_skips_and_counts_unreadable_rows(pool: sqlx::PgPool) {
    let old_state = secrets_state(&pool, "old-key", None);
    let third_state = secrets_state(&pool, "third-key", None);
    let new_state = secrets_state(&pool, "new-key", Some("old-key"));
    let old_id = old_state.create_secret_impl(test_credential()).await.unwrap();
    let third_id = third_state.create_secret_impl(test_credential()).await.unwrap();
    let corrupt_bytes = b"not a pgp message".to_vec();
    let corrupt_id = SecretId::from(
        sqlx::query_scalar::<_, uuid::Uuid>(
            "INSERT INTO secret (secret) VALUES ($1) RETURNING secret_id",
        )
        .bind(corrupt_bytes.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap(),
    );
    let third_before = ciphertext(&pool, third_id).await;

    let report = new_state
        .reencrypt_secrets_with_previous_key()
        .await
        .unwrap()
        .unwrap();

    assert_eq!(report, ReencryptReport { scanned: 3, reencrypted: 1, unreadable: 2 });
    let new_only = secrets_state(&pool, "new-key", None);
    let read = new_only
        .get_secret_by_id_impl::<StorageCredential>(old_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.secret, test_credential());
    assert_eq!(ciphertext(&pool, third_id).await, third_before);
    assert_eq!(ciphertext(&pool, corrupt_id).await, corrupt_bytes);
    assert!(logs_contain(
        "Secret cannot be decrypted with the current or previous encryption key; skipping"
    ));
    assert!(logs_contain(&third_id.to_string()));
    assert!(logs_contain(&corrupt_id.to_string()));
    assert!(logs_contain("Secret re-encryption pass finished"));
    assert!(logs_contain("reencrypted=1"));
    assert!(!logs_contain("old-key"));
    assert!(!logs_contain("new-key"));
    assert!(!logs_contain("third-key"));
}

#[lakekeeper_storage_postgres::db_test]
async fn test_reencrypt_with_previous_key_equal_to_current_key_does_nothing(
    pool: sqlx::PgPool,
) {
    let state = secrets_state(&pool, "same-key", Some("same-key"));
    let id = state.create_secret_impl(test_credential()).await.unwrap();
    let before = ciphertext(&pool, id).await;

    let report = state.reencrypt_secrets_with_previous_key().await.unwrap().unwrap();

    assert_eq!(report, ReencryptReport { scanned: 0, reencrypted: 0, unreadable: 0 });
    assert_eq!(ciphertext(&pool, id).await, before);
    assert_eq!(updated_at(&pool, id).await, None);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_reencrypt_without_previous_key_does_nothing(pool: sqlx::PgPool) {
    let old_state = secrets_state(&pool, "old-key", None);
    let id = old_state.create_secret_impl(test_credential()).await.unwrap();
    let before = ciphertext(&pool, id).await;
    for state in [
        secrets_state(&pool, "new-key", None),
        secrets_state(&pool, "new-key", Some("")),
    ] {
        let report = state.reencrypt_secrets_with_previous_key().await.unwrap().unwrap();
        assert_eq!(report, ReencryptReport { scanned: 0, reencrypted: 0, unreadable: 0 });
    }
    assert_eq!(ciphertext(&pool, id).await, before);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_reencrypt_converts_row_written_with_previous_key_after_pass(pool: sqlx::PgPool) {
    let old_state = secrets_state(&pool, "old-key", None);
    let new_state = secrets_state(&pool, "new-key", Some("old-key"));
    let first_id = old_state.create_secret_impl(test_credential()).await.unwrap();
    let first_report = new_state
        .reencrypt_secrets_with_previous_key()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first_report, ReencryptReport { scanned: 1, reencrypted: 1, unreadable: 0 });

    let late_id = old_state.create_secret_impl(test_credential()).await.unwrap();
    let read = new_state
        .get_secret_by_id_impl::<StorageCredential>(late_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.secret, test_credential());

    let second_report = new_state
        .reencrypt_secrets_with_previous_key()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second_report, ReencryptReport { scanned: 2, reencrypted: 1, unreadable: 0 });
    let new_only = secrets_state(&pool, "new-key", None);
    for id in [first_id, late_id] {
        let read = new_only
            .get_secret_by_id_impl::<StorageCredential>(id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.secret, test_credential());
    }
}

#[lakekeeper_storage_postgres::db_test]
async fn test_reencrypt_preserves_rows_created_concurrently_with_current_key(
    pool: sqlx::PgPool,
) {
    let old_state = secrets_state(&pool, "old-key", None);
    let new_state = secrets_state(&pool, "new-key", Some("old-key"));
    let mut old_ids = Vec::new();
    for _ in 0..10 {
        old_ids.push(old_state.create_secret_impl(test_credential()).await.unwrap());
    }
    let writer_state = new_state.clone();
    let writer = async move {
        let mut ids = Vec::new();
        for _ in 0..10 {
            ids.push(writer_state.create_secret_impl(test_credential()).await.unwrap());
        }
        ids
    };
    let (result, new_ids) = tokio::join!(new_state.reencrypt_secrets_with_previous_key(), writer);
    let report = result.unwrap().unwrap();
    assert_eq!(report.reencrypted, 10);
    assert_eq!(report.unreadable, 0);
    for id in &new_ids {
        assert_eq!(updated_at(&pool, *id).await, None);
    }
    let new_only = secrets_state(&pool, "new-key", None);
    for id in old_ids.into_iter().chain(new_ids) {
        let read = new_only
            .get_secret_by_id_impl::<StorageCredential>(id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.secret, test_credential());
    }
}

#[lakekeeper_storage_postgres::db_test]
async fn test_reencrypt_binds_keys_with_sql_special_characters(pool: sqlx::PgPool) {
    let old_key = "old'key\\; --";
    let new_key = "new'key\\; --";
    let old_state = secrets_state(&pool, old_key, None);
    let new_state = secrets_state(&pool, new_key, Some(old_key));
    let id = old_state.create_secret_impl(test_credential()).await.unwrap();
    let before = ciphertext(&pool, id).await;

    let report = new_state
        .reencrypt_secrets_with_previous_key()
        .await
        .unwrap()
        .unwrap();

    assert_eq!(report, ReencryptReport { scanned: 1, reencrypted: 1, unreadable: 0 });
    assert_ne!(ciphertext(&pool, id).await, before);
    let new_only = secrets_state(&pool, new_key, None);
    let read = new_only
        .get_secret_by_id_impl::<StorageCredential>(id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.secret, test_credential());
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test -p lakekeeper-storage-postgres secrets::tests::test_reencrypt_converts_previous_key_rows_and_skips_current_key_rows`
Expected: compile errors for missing `ReencryptReport`, `reencrypt_secrets_with_previous_key`, `SECRET_REENCRYPT_LOCK_KEY`, `decrypt_secret`.

- [ ] **Step 3: Implement the re-encryption pass**

In `secrets.rs`:
- Add `ReencryptReport`, `SECRET_REENCRYPT_LOCK_KEY`, `EncryptedSecretRow`, and `decrypt_secret` from `Interfaces`; re-export `ReencryptReport` from `lib.rs`.
- Implement `reencrypt_secrets_with_previous_key` on `SecretsState`:
  1. Return `Ok(Some(ReencryptReport::default()))` immediately when `self.previous_key` is `None` or equals `self.current_key`; take no lock and read no rows.
  2. Build `let catalog_state = crate::CatalogState::from_pools(self.read_pool(), self.write_pool());` and `let _lock = crate::PostgresAdvisoryLock::try_acquire(&catalog_state, SECRET_REENCRYPT_LOCK_KEY).await?;`. Return `Ok(None)` when `try_acquire` returns `None`. Keep the guard alive for the whole pass; document on the method that the write pool needs at least 2 connections because the guard holds one connection.
  3. Fetch all rows with `sqlx::query_as!(EncryptedSecretRow, r#"SELECT secret_id, secret FROM secret"#).fetch_all(&self.write_pool()).await?`. Use the write pool, not the read pool, so rows written just before the pass are visible and updates go to the primary.
  4. For each row, increment `scanned`. Call `decrypt_secret(&self.write_pool(), &row.secret, &self.current_key).await`:
     - `Ok(_)`: skip the row.
     - `Err(error)` with `error.as_database_error().is_some()`: call `decrypt_secret(&self.write_pool(), &row.secret, previous_key).await`.
       - `Ok(plaintext)`: execute `UPDATE secret SET secret = pgp_sym_encrypt($2, $3, 'cipher-algo=aes256') WHERE secret_id = $1 AND secret = $4` on `&self.write_pool()` with `row.secret_id`, `plaintext`, `self.current_key`, `row.secret`; increment `reencrypted` only when `rows_affected() == 1` (0 means a concurrent delete or change; skip it).
       - `Err(error)` with `error.as_database_error().is_some()`: increment `unreadable` and log `tracing::warn!(secret_id = %row.secret_id, "Secret cannot be decrypted with the current or previous encryption key; skipping")`.
       - Any other error from either decrypt: return it as an `anyhow::Error` with context and abort the pass.
     - Any other error from the current-key decrypt: return it as an `anyhow::Error` with context and abort the pass.
  5. Build the report, log `tracing::info!(scanned = report.scanned, reencrypted = report.reencrypted, unreadable = report.unreadable, "Secret re-encryption pass finished")`, and return `Ok(Some(report))`.
- Do not wrap the loop in a transaction: a wrong-key `pgp_sym_decrypt` aborts the current Postgres transaction, and each statement on `&self.write_pool()` runs in autocommit so failures stay isolated. Never acquire a connection while another transaction is open. Do not log keys or plaintext and do not invalidate `SECRETS_CACHE`.
- Run `just sqlx-prepare` with Postgres running and `DATABASE_URL` set to the migrated dev database; it writes the new `.sqlx/query-*.json` entries for the decrypt, select and update macros. Inspect `git status --short .sqlx` and commit only those entries (plus any refreshed entries if the SQL text in `fetch_secret_row` changed).

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test -p lakekeeper-storage-postgres secrets::tests`
Expected: all PASS, including the eight new re-encryption tests. (The unreadable-row test requires `#[cfg_attr(test, tracing_test::traced_test)]` after `#[lakekeeper_storage_postgres::db_test]` so `logs_contain` sees the pass logs.)

- [ ] **Step 5: Format, lint, update graph, commit**

Run:
```bash
cargo fmt --all
cargo clippy -p lakekeeper-storage-postgres --all-targets --all-features -- -D warnings
just graph
git add crates/lakekeeper-storage-postgres/src/secrets.rs crates/lakekeeper-storage-postgres/src/lib.rs .sqlx graphify-out/graph.json
git commit -m "feat(storage): re-encrypt postgres secrets with the current key"
```
Expected: formatter and clippy exit 0; `.sqlx/` contains the new query entries.

---

### Task 4: Run the re-encryption pass on server startup

**Files:**
- Modify: `crates/lakekeeper-bin/src/serve.rs`
- Test: `crates/lakekeeper-bin/src/serve.rs` (`mod tests`)

**Interfaces:**
- Consumes: Task 3 `SecretsState::reencrypt_secrets_with_previous_key(&self) -> anyhow::Result<Option<ReencryptReport>>`; Task 1 `DynAppConfig::pg_encryption_key_previous: Option<String>`; existing `lakekeeper::serve::RegisterBackgroundServiceFn<A, C, S>` and `ServeConfiguration::register_additional_background_services_fn`; `SecretsEnum::Postgres(PgSecretsState)`; `PgSecretsState: Clone`.
- Produces in `crates/lakekeeper-bin/src/serve.rs`:
  - `fn should_reencrypt_secrets(pg: &lakekeeper_storage_postgres::config::DynAppConfig) -> bool` returning true when `pg.pg_encryption_key_previous.as_deref().is_some_and(|key| !key.is_empty())`.
  - `fn reencrypt_previous_key_service<A, C, S>(secrets: PgSecretsState) -> RegisterBackgroundServiceFn<A, C, S> where A: Authorizer, C: CatalogStore, S: SecretStore`.
  - Private `struct ServeResources { stats: Vec<Arc<dyn EndpointStatisticsSink + 'static>>, events: EventDispatcher, reencrypt_secrets: Option<PgSecretsState> }`. `serve_with_authn` takes `resources: ServeResources` in place of separate `stats` and `events` (5 arguments), and `serve_inner` takes `resources: ServeResources` in place of `stats` and `events` (6 arguments). Grouping these keeps both functions within clippy's argument limit instead of adding an eighth parameter to `serve_inner`.
  - `serve_default` computes `reencrypt_secrets` as `match &secrets { SecretsEnum::Postgres(pg) if should_reencrypt_secrets(&lakekeeper_storage_postgres::config::CONFIG) => Some(pg.clone()), _ => None }`, builds `ServeResources { stats, events, reencrypt_secrets }`, and passes it through; `serve_inner` destructures `resources` and adds the built register fn to `ServeConfiguration::register_additional_background_services_fn`.
  - The service closure spawns one task in `service_futures`, calls the pass, and logs:
    - `Ok(Some(report))`: `tracing::debug!(?report, "Secret re-encryption pass completed")` (the pass logs the info summary),
    - `Ok(None)`: `tracing::info!("Secret re-encryption pass skipped: another Lakekeeper instance holds the lock")`,
    - `Err(error)`: `tracing::error!(%error, "Secret re-encryption pass failed; secrets stored with the previous key remain readable")`.
    After the pass the task awaits `cancellation_token.cancelled().await` and returns `Ok(())`; the register fn returns `Ok(vec![("Secret Re-encryption".to_string(), handle)])`.

- [ ] **Step 1: Write a failing wiring test in `crates/lakekeeper-bin/src/serve.rs`**

Append:

```rust
#[cfg(test)]
mod tests {
    use lakekeeper_storage_postgres::config::DynAppConfig;

    use super::*;

    #[test]
    fn test_should_reencrypt_secrets_only_with_previous_key() {
        let mut config = DynAppConfig::default();
        assert!(!should_reencrypt_secrets(&config));
        config.pg_encryption_key_previous = Some(String::new());
        assert!(!should_reencrypt_secrets(&config));
        config.pg_encryption_key_previous = Some("old-key".to_string());
        assert!(should_reencrypt_secrets(&config));
    }
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `cargo test -p lakekeeper-bin serve::tests::test_should_reencrypt_secrets_only_with_previous_key`
Expected: compile error: cannot find function `should_reencrypt_secrets`.

- [ ] **Step 3: Implement the startup service and wire it through**

In `serve.rs`:
- Add `should_reencrypt_secrets` and `reencrypt_previous_key_service` from `Interfaces`. The service task must wait for cancellation after the pass: `lakekeeper::serve` treats a background service that returns `Ok(())` while running as a fatal exit ("finished successfully but was supposed to run indefinitely").
- Add `ServeResources` and thread it through `serve_with_authn` and `serve_inner` in place of the separate `stats` and `events` parameters; in `serve_default`, compute `reencrypt_secrets` from `&secrets` and `lakekeeper_storage_postgres::config::CONFIG` before moving `secrets` into `serve_with_authn`, build `ServeResources { stats, events, reencrypt_secrets }`, and pass it in both authorizer arms.
- In `serve_inner`, destructure `resources`, build `let mut background_services: Vec<RegisterBackgroundServiceFn<A, C, S>> = Vec::new();`, push `reencrypt_previous_key_service(pg_secrets)` when `reencrypt_secrets` is `Some`, and add `.register_additional_background_services_fn(background_services)` to the `ServeConfiguration` builder.
- Log pass failures and keep serving (reads still work through the previous key); do not return an error from the background service for a failed pass.

- [ ] **Step 4: Run the test to verify it passes**

Run: `cargo test -p lakekeeper-bin serve::tests::test_should_reencrypt_secrets_only_with_previous_key`
Expected: PASS; the whole binary target compiles with the threaded parameter and register fn types.

- [ ] **Step 5: Format, lint, update graph, commit**

Run:
```bash
cargo fmt --all
cargo clippy -p lakekeeper-bin --all-features --all-targets -- -D warnings
cargo clippy -p lakekeeper-bin --no-default-features --all-targets -- -D warnings
just graph
git add crates/lakekeeper-bin/src/serve.rs graphify-out/graph.json
git commit -m "feat(bin): run postgres secret re-encryption on startup"
```
Expected: tests and clippy exit 0. Omit `graphify-out/graph.json` if unchanged.

---

### Task 5: Document the previous key and rotation procedure

**Files:**
- Modify: `docs/docs/configuration.md`
- Modify: `docs/docs/production.md`

**Interfaces:**
- Consumes: env names `LAKEKEEPER__PG_ENCRYPTION_KEY` and `LAKEKEEPER__PG_ENCRYPTION_KEY_PREVIOUS`; behavior from Tasks 1–4 (empty or unset previous key disables fallback; startup pass re-encrypts previous-key rows and logs the count; one instance runs the pass at a time).

- [ ] **Step 1: Update `docs/docs/configuration.md`**

In the Persistence Store table, directly after the `LAKEKEEPER__PG_ENCRYPTION_KEY` row, add:

```markdown
| `LAKEKEEPER__PG_ENCRYPTION_KEY_PREVIOUS` | `old-encryption-key` | — | If `LAKEKEEPER__SECRET_BACKEND=postgres`, Lakekeeper decrypts secrets with this previous key during a key rotation and re-encrypts them with `LAKEKEEPER__PG_ENCRYPTION_KEY` on startup. Unset or empty disables the previous key. See [Rotating the Postgres encryption key](./production.md#rotating-the-postgres-encryption-key). |
```

In the Task Queues section, replace the headless-worker sentence with:

```markdown
To scale workers independently of the API, run additional headless instances with `LAKEKEEPER__SERVE_HTTP_API=false` (see [General](#general)). They need the same configuration as the API pods, including `LAKEKEEPER__PG_ENCRYPTION_KEY` and, during a key rotation, `LAKEKEEPER__PG_ENCRYPTION_KEY_PREVIOUS`. They process tasks without serving the API. To start them only when tasks wait, see [Task Queue Demand](./monitoring.md#task-queue-demand).
```

- [ ] **Step 2: Update `docs/docs/production.md`**

Change the Postgres secret backend checklist bullet to:

```markdown
* If the default Postgres secret backend is used, ensure that `LAKEKEEPER__PG_ENCRYPTION_KEY` is set to a long random string. To change it, follow [Rotating the Postgres encryption key](#rotating-the-postgres-encryption-key).
```

Append the section:

```markdown
## Rotating the Postgres encryption key

You can change `LAKEKEEPER__PG_ENCRYPTION_KEY` without re-entering warehouse credentials. Lakekeeper decrypts secrets with the current key or the previous key, encrypts new secrets with the current key, and re-encrypts secrets stored with the previous key on startup. The procedure needs no database migration and works with several Lakekeeper instances.

1. Set `LAKEKEEPER__PG_ENCRYPTION_KEY` to the current key and `LAKEKEEPER__PG_ENCRYPTION_KEY_PREVIOUS` to the new key on all instances, then restart them. All instances accept both keys and keep storing secrets with the current key; nothing is re-encrypted.
2. Set `LAKEKEEPER__PG_ENCRYPTION_KEY` to the new key and `LAKEKEEPER__PG_ENCRYPTION_KEY_PREVIOUS` to the old key on all instances, then restart them. All instances accept both keys and store new secrets with the new key.
3. Restart one instance after all instances run with the new key. On startup it re-encrypts secrets stored with the old key and logs the number of re-encrypted secrets; check that its log reports the re-encryption pass finished before you continue.
4. Remove `LAKEKEEPER__PG_ENCRYPTION_KEY_PREVIOUS` from all instances and restart them.
```

- [ ] **Step 3: Verify docs formatting and claims**

Run: `git diff --check docs/docs/configuration.md docs/docs/production.md`
Expected: exit 0. Confirm every env var, default and behavior in the added text matches Tasks 1–4, each paragraph is one line, the link anchors (`#rotating-the-postgres-encryption-key`) match the heading slug, and no architecture or protocol detail is left in the operator procedure.

- [ ] **Step 4: Commit**

```bash
git add docs/docs/configuration.md docs/docs/production.md
git commit -m "docs: document postgres secret key rotation"
```

---

### Task 6: Final verification

**Files:** none expected to change.

- [ ] **Step 1: Run repo checks and targeted tests**

Run, in order (Postgres running and `DATABASE_URL` set for the database tests and any `sqlx` check):
- `just check-format` — expected exit 0.
- `just check-cargo-sort` — expected exit 0.
- `cargo test -p lakekeeper-storage-postgres config::tests` — expected all PASS.
- `cargo test -p lakekeeper-storage-postgres secrets::tests` — expected all PASS.
- `cargo test -p lakekeeper-bin serve::tests::test_should_reencrypt_secrets_only_with_previous_key` — expected PASS.
- `just check-clippy` — expected all clippy invocations (all workspace feature combinations) exit 0. Do not silence lints.
- `git diff --name-only d1b228a1 -- crates/lakekeeper-storage-postgres/migrations` — expected empty output (no schema migration).
- `git diff --name-only d1b228a1 -- crates/lakekeeper/src/service/secrets.rs` — expected empty output (`SecretStore` trait and cache untouched).

- [ ] **Step 2: Fix any drift and commit if files changed**

If formatting or sorting changed files, run `just fix-format` and commit with `git commit -m "chore: format postgres secret key rotation"`. If clippy fails, fix the code structurally rather than adding a lint allow; if an allow is genuinely required, add the structural reason in a trailing comment. If `just sqlx-prepare` must be rerun, commit the `.sqlx/` changes with `git commit -m "chore: refresh sqlx metadata for secret rotation"`.

- [ ] **Step 3: Confirm clean state**

Run: `git status --short` — expected empty output; `git log --oneline -6` shows the task commits.

## Notes / Out of Scope

- Vault KV2 key rotation, more than one previous key, key ids or version columns, CLI commands or admin endpoints, and Helm chart changes are out of scope by the design.
- The startup pass is registered from `lakekeeper-bin::serve` for both API-serving and headless processes that build the Postgres secrets backend; the advisory lock keeps the pass single-flight across all of them.
