# Postgres SecretStore Key Rotation

Issue: lakekeeper/lakekeeper#218
Date: 2026-12-25
Status: Approved

## Intent

Operators need to change `LAKEKEEPER__PG_ENCRYPTION_KEY` without re-entering warehouse storage credentials. Secrets are encrypted with that single key in the Postgres secret store, so changing the key makes stored credentials unreadable. From the issue: accept the previous key for decryption and re-encrypt stored secrets with the new key.

## Goals

- Decrypt secrets encrypted with the current key or the previous key.
- Always encrypt new and updated secrets with the current key.
- Re-encrypt stored secrets from the previous key to the current key automatically.
- Safe with multiple replicas and restarts: idempotent, serialized with a Postgres advisory lock.
- No database schema migration and no `SecretStore` trait change (downstream API unchanged).

## Non-goals

- More than one previous key or a chain of keys.
- Key rotation for the Vault KV2 secret backend.
- A CLI subcommand or admin API to trigger re-encryption.
- Storing a key id or version on secret rows.

## Approaches

1. **Automatic re-encryption at server startup (chosen).** The operator sets the new key plus the previous key and restarts. One replica takes an advisory lock and re-encrypts old-key rows. Matches the issue's built-in scope with no new commands or endpoints.
2. **Explicit CLI command or admin route (rejected).** Gives precise control over when writes happen, but adds surface and an operator step, and still needs the previous key configured in running servers.

## Design

- **Config** (`crates/lakekeeper-storage-postgres/src/config.rs`): add optional `pg_encryption_key_previous` to `DynAppConfig`, read from `LAKEKEEPER__PG_ENCRYPTION_KEY_PREVIOUS` (the legacy `ICEBERG_REST__` prefix works through the existing figment setup). Unset or empty means no previous key.
- **Reads** (`get_secret_by_id_impl` in `crates/lakekeeper-storage-postgres/src/secrets.rs`): try the current key; if decryption fails and a previous key is configured, retry with the previous key. A missing secret still returns `None`.
- **Writes** (`create_secret_impl`): always encrypt with the current key.
- **Re-encryption**: a Postgres-specific pass on `SecretsState` runs once at server startup as a background service. Take the existing advisory lock so only one replica runs it at a time. For each row in `secret`: if it decrypts with the current key, skip; else if it decrypts with the previous key, update it encrypted with the current key; else log a warning. Log the number of rows re-encrypted. The pass is idempotent and races safely with normal writes (new rows use the current key and are skipped) and deletes.
- **Secret cache**: decrypted entries in `SECRETS_CACHE` are keyed by secret id and stay valid when only the ciphertext changes; no cache invalidation is needed.
- **Docs**:
    - `docs/docs/configuration.md`: add `LAKEKEEPER__PG_ENCRYPTION_KEY_PREVIOUS` to the Persistence Store table.
    - Rotation procedure in `docs/docs/production.md`:
        1. Roll out all replicas with current key = old key and previous key = new key. Nothing is re-encrypted; old replicas keep reading.
        2. Roll out all replicas with current key = new key and previous key = old key. Writes use the new key; both old and new replicas can decrypt both keys.
        3. After all replicas run the new key, restart one replica so the re-encryption pass runs with no old-key writers left; check its log for the re-encrypted count.
        4. Remove the previous key once no rows remain encrypted with the old key.

## Verification

- Config parsing tests for `LAKEKEEPER__PG_ENCRYPTION_KEY_PREVIOUS` (set, unset, empty).
- `db_test`s on the Postgres secret store for: read fallback to previous key; missing secret still `None`; re-encryption converts previous-key rows to current-key rows and leaves current-key rows untouched; a wrong-key or corrupt row is logged and skipped.
- Existing secret tests and clippy pass: `cargo test -p lakekeeper-storage-postgres secrets` and `just check-clippy`.

Acceptance criteria: Only the one new file exists and is committed; `git status` shows no other changes staged or committed by this task. Follow wt-worktrees / AGENTS rules: no worktree operations needed here; run the commit in the main working tree with:
git add -- docs/superpowers/specs/2026-12-25-postgres-secret-key-rotation-design.md && git commit -m "docs: add key rotation design for postgres secret store" -- docs/superpowers/specs/2026-12-25-postgres-secret-key-rotation-design.md
