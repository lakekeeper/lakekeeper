use std::sync::Arc;

use lakekeeper::{
    SecretBackend,
    limes::Authenticator,
    serve::{RegisterBackgroundServiceFn, ServeConfiguration, serve},
    service::{
        CatalogStore, SecretStore,
        authn::{BuiltInAuthenticators, get_default_authenticator_from_config},
        authz::Authorizer,
        endpoint_statistics::EndpointStatisticsSink,
        events::EventDispatcher,
    },
    tracing,
};
use lakekeeper_storage_postgres::{
    CatalogState, PostgresBackend, PostgresStatisticsSink, SecretsState as PgSecretsState,
    get_reader_pool, get_writer_pool,
};

#[cfg(feature = "ui")]
use crate::ui;
use crate::{
    authorizer::AuthorizerEnum, events::get_default_cloud_event_backends_from_config,
    secrets::SecretsEnum,
};

pub(crate) async fn serve_default(bind_addr: std::net::SocketAddr) -> anyhow::Result<()> {
    let (catalog, secrets, stats) = get_default_catalog_from_config().await?;
    let server_id = <PostgresBackend as CatalogStore>::get_server_info(catalog.clone())
        .await?
        .server_id();
    // Events implement interior mutability.
    let events = EventDispatcher::new(vec![]);
    let authorizer = AuthorizerEnum::init_from_env(server_id).await?;
    let stats = vec![stats];
    let reencrypt_secrets = match &secrets {
        SecretsEnum::Postgres(pg)
            if should_reencrypt_secrets(&lakekeeper_storage_postgres::config::CONFIG) =>
        {
            Some(pg.clone())
        }
        _ => None,
    };
    let resources = ServeResources {
        stats,
        events,
        reencrypt_secrets,
    };

    match authorizer {
        AuthorizerEnum::AllowAll(authz) => {
            tracing::info!("Using AllowAll authorizer");
            serve_with_authn::<PostgresBackend, _, _>(bind_addr, secrets, catalog, authz, resources)
                .await
        }
        AuthorizerEnum::OpenFGA(authz) => {
            tracing::info!("Using OpenFGA authorizer");
            serve_with_authn::<PostgresBackend, _, _>(
                bind_addr, secrets, catalog, *authz, resources,
            )
            .await
        }
    }
}

struct ServeResources {
    stats: Vec<Arc<dyn EndpointStatisticsSink + 'static>>,
    events: EventDispatcher,
    reencrypt_secrets: Option<PgSecretsState>,
}

fn should_reencrypt_secrets(pg: &lakekeeper_storage_postgres::config::DynAppConfig) -> bool {
    pg.pg_encryption_key_previous
        .as_deref()
        .is_some_and(|key| !key.is_empty())
}

fn reencrypt_previous_key_service<A, C, S>(
    secrets: PgSecretsState,
) -> RegisterBackgroundServiceFn<A, C, S>
where
    A: Authorizer,
    C: CatalogStore,
    S: SecretStore,
{
    Box::new(move |service_futures, cancellation_token, _state| {
        Box::pin(async move {
            let handle = service_futures.spawn(async move {
                match secrets.reencrypt_secrets_with_previous_key().await {
                    Ok(Some(report)) => {
                        tracing::debug!(?report, "Secret re-encryption pass completed");
                    }
                    Ok(None) => {
                        tracing::info!(
                            "Secret re-encryption pass skipped: another Lakekeeper instance holds the lock"
                        );
                    }
                    Err(error) => {
                        tracing::error!(
                            %error,
                            "Secret re-encryption pass failed; secrets stored with the previous key remain readable"
                        );
                    }
                }
                cancellation_token.cancelled().await;
                Ok(())
            });
            Ok(vec![("Secret Re-encryption".to_string(), handle)])
        })
    })
}

async fn serve_with_authn<C: CatalogStore, S: SecretStore, A: Authorizer>(
    bind: std::net::SocketAddr,
    secret: S,
    catalog: C::State,
    authz: A,
    resources: ServeResources,
) -> anyhow::Result<()> {
    // A headless worker (serve_http_api disabled) serves no authenticated
    // requests, so it skips the authenticator. It still uses the configured
    // authorizer (set up in `serve_default`): maintenance tasks delete
    // authorization state (e.g. the tabular expiration queue removes relations of
    // expired tables), so `AllowAll` would silently leak those relations.
    //
    // Otherwise use the upstream config-driven authenticator — supports both
    // single-provider (OPENID_PROVIDER_URI) and multi-provider (OPENID_PROVIDERS).
    let authentication = if lakekeeper::CONFIG.serve_http_api {
        get_default_authenticator_from_config().await?
    } else {
        None
    };

    serve_inner::<C, _, _, BuiltInAuthenticators>(
        bind,
        secret,
        catalog,
        authz,
        authentication,
        resources,
    )
    .await
}

async fn serve_inner<C: CatalogStore, S: SecretStore, A: Authorizer, N: Authenticator + 'static>(
    bind: std::net::SocketAddr,
    secrets: S,
    catalog: C::State,
    authorizer: A,
    authenticator: Option<N>,
    resources: ServeResources,
) -> anyhow::Result<()> {
    let ServeResources {
        stats,
        events,
        reencrypt_secrets,
    } = resources;
    let cloud_event_sinks = get_default_cloud_event_backends_from_config().await?;
    let mut background_services: Vec<RegisterBackgroundServiceFn<A, C, S>> = Vec::new();
    if let Some(pg_secrets) = reencrypt_secrets {
        background_services.push(reencrypt_previous_key_service(pg_secrets));
    }

    let config = ServeConfiguration::<C, _, _, _>::builder()
        .bind_addr(bind)
        .secrets_state(secrets)
        .catalog_state(catalog)
        .authorizer(authorizer)
        .authenticator(authenticator)
        .stats(stats)
        .modify_router_fn(Some(add_ui_routes))
        .cloud_event_sinks(cloud_event_sinks)
        .event_dispatcher(Some(events))
        .register_additional_background_services_fn(background_services)
        .build();

    serve(config).await
}

fn add_ui_routes(router: lakekeeper::axum::Router) -> lakekeeper::axum::Router {
    #[cfg(feature = "ui")]
    {
        let ui_router = ui::get_ui_router();
        router.merge(ui_router)
    }

    #[cfg(not(feature = "ui"))]
    router
}

/// Build the default catalog state + secrets backend + endpoint statistics
/// sink from the binary's runtime configuration.
async fn get_default_catalog_from_config() -> anyhow::Result<(
    CatalogState,
    SecretsEnum,
    Arc<dyn EndpointStatisticsSink + 'static>,
)> {
    use lakekeeper_storage_postgres::config::{CONFIG as PG_CONFIG, DEFAULT_ENCRYPTION_KEY};

    if lakekeeper::CONFIG.secret_backend == SecretBackend::Postgres
        && PG_CONFIG.pg_encryption_key == DEFAULT_ENCRYPTION_KEY
    {
        tracing::warn!(
            "THIS IS UNSAFE! Using default encryption key for secrets in postgres, \
             please set a proper key using LAKEKEEPER__PG_ENCRYPTION_KEY environment variable."
        );
    }

    let read_pool = get_reader_pool(
        PG_CONFIG
            .to_pool_opts()
            .max_connections(PG_CONFIG.pg_read_pool_connections),
    )
    .await?;
    let write_pool = get_writer_pool(
        PG_CONFIG
            .to_pool_opts()
            .max_connections(PG_CONFIG.pg_write_pool_connections),
    )
    .await?;

    let catalog_state = CatalogState::from_pools(read_pool.clone(), write_pool.clone());
    catalog_state.spawn_pool_metrics();

    let secrets_state: SecretsEnum = match lakekeeper::CONFIG.secret_backend {
        SecretBackend::KV2 => lakekeeper_secrets_kv2::SecretsState::from_config(
            lakekeeper_secrets_kv2::config::CONFIG
                .kv2
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("Need vault config to use vault as backend"))?,
        )
        .await?
        .into(),
        SecretBackend::Postgres => {
            PgSecretsState::from_pools(read_pool.clone(), write_pool.clone()).into()
        }
    };

    let stats_sink = Arc::new(PostgresStatisticsSink::new(
        catalog_state.read_pool(),
        catalog_state.write_pool(),
    ));

    Ok((catalog_state, secrets_state, stats_sink))
}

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
