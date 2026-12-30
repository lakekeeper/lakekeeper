pub(crate) mod commit_tables;
pub(crate) mod compression_codec;
mod config;
pub mod generic_tables;
pub(crate) mod io;
pub(crate) mod labels;
mod metrics;
pub mod namespace;
#[cfg(feature = "s3-signer")]
mod s3_signer;
pub mod tables;
pub(crate) mod tabular;
pub mod views;

use std::{
    collections::HashMap,
    fmt::{Debug, Display},
    marker::PhantomData,
    sync::Arc,
};

pub use compression_codec::{
    CompressionCodec, MAX_DECOMPRESSED_BYTES, decompress_metadata, metadata_reader,
};
use futures::future::BoxFuture;
use iceberg::spec::{TableMetadata, ViewMetadata};
use iceberg_ext::catalog::rest::IcebergErrorResponse;
pub use namespace::{MAX_NAMESPACE_DEPTH, NAMESPACE_ID_PROPERTY, UNSUPPORTED_NAMESPACE_PROPERTIES};

use crate::{
    CONFIG, WarehouseId,
    api::{
        ErrorModel, Result,
        iceberg::v1::{PageToken, Prefix},
    },
    request_metadata::ArcRequestMetadata,
    service::{
        CatalogStore, ReadTransaction,
        authz::{Authorizer, CatalogWarehouseAction, ListedPage, require_soft_deletion_skip},
        events::{APIEventContext, EventDispatcher},
        requested_objects::WarehouseDecisionScope,
        secrets::SecretStore,
        storage::StorageCredential,
    },
};

pub trait MetadataProperties {
    fn properties(&self) -> &HashMap<String, String>;
}

macro_rules! impl_metadata_properties {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl MetadataProperties for $ty {
                fn properties(&self) -> &HashMap<String, String> {
                    self.properties()
                }
            }

            impl MetadataProperties for &$ty {
                fn properties(&self) -> &HashMap<String, String> {
                    (*self).properties()
                }
            }

            impl MetadataProperties for &mut $ty {
                fn properties(&self) -> &HashMap<String, String> {
                    (**self).properties()
                }
            }

            impl MetadataProperties for Arc<$ty> {
                fn properties(&self) -> &HashMap<String, String> {
                    self.as_ref().properties()
                }
            }

            impl MetadataProperties for &Arc<$ty> {
                fn properties(&self) -> &HashMap<String, String> {
                    self.as_ref().properties()
                }
            }

            impl MetadataProperties for Box<$ty> {
                fn properties(&self) -> &HashMap<String, String> {
                    self.as_ref().properties()
                }
            }

            impl MetadataProperties for &Box<$ty> {
                fn properties(&self) -> &HashMap<String, String> {
                    self.as_ref().properties()
                }
            }
        )+
    };
}

impl_metadata_properties!(TableMetadata, ViewMetadata);

#[derive(Clone, Debug)]

pub struct CatalogServer<C: CatalogStore, A: Authorizer, S: SecretStore> {
    auth_handler: PhantomData<A>,
    catalog_backend: PhantomData<C>,
    secret_store: PhantomData<S>,
}

fn require_warehouse_id(prefix: Option<&Prefix>) -> std::result::Result<WarehouseId, ErrorModel> {
    WarehouseId::from_str_or_bad_request(
        prefix
            .ok_or_else(|| {
                tracing::debug!("No prefix specified.");
                ErrorModel::bad_request(
                    "No prefix specified. The warehouse-id must be provided as prefix in the URL."
                        .to_string(),
                    "NoPrefixProvided",
                    None,
                )
            })?
            .as_ref(),
    )
}

/// Requires `ModifySoftDeletion` on `warehouse` for a call that skips its soft-deletion window.
/// The check gets an audit record of its own on the warehouse, after the call's record.
pub(crate) async fn authorize_soft_deletion_skip<A: Authorizer>(
    authorizer: &A,
    request_metadata: ArcRequestMetadata,
    dispatcher: EventDispatcher,
    warehouse: &WarehouseDecisionScope,
) -> Result<()> {
    let event_ctx = APIEventContext::for_warehouse(
        request_metadata,
        dispatcher,
        warehouse.warehouse().warehouse_id,
        CatalogWarehouseAction::ModifySoftDeletion,
    );
    let result = require_soft_deletion_skip(authorizer, &event_ctx.deciding(), warehouse).await;
    event_ctx.record_decided(result)?;
    Ok(())
}

/// The storage credential stored under `secret`, if there is one.
pub async fn maybe_get_secret<S: SecretStore>(
    secret: Option<crate::SecretId>,
    state: &S,
) -> Result<Option<Arc<StorageCredential>>, IcebergErrorResponse> {
    if let Some(secret_id) = secret {
        Ok(Some(
            state.require_storage_secret_by_id(secret_id).await?.secret,
        ))
    } else {
        Ok(None)
    }
}

pub struct UnfilteredPage<Entity, EntityId> {
    pub entities: Vec<Entity>,
    pub entity_ids: Vec<EntityId>,
    pub page_tokens: Vec<String>,
    pub authz_approved: Vec<bool>,
    pub n_filtered: usize,
    pub page_size: usize,
    /// The step that decided `authz_approved`.
    decided_in: ListedPage,
}

impl<T, Z> Debug for UnfilteredPage<T, Z> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FetchResult")
            .field("page_tokens", &self.page_tokens)
            .field("authz_mask", &self.authz_approved)
            .field("n_filtered", &self.n_filtered)
            .field("page_size", &self.page_size)
            .finish()
    }
}

impl<Entity, EntityId: Display> UnfilteredPage<Entity, EntityId> {
    #[must_use]
    pub(crate) fn new(
        entities: Vec<Entity>,
        entity_ids: Vec<EntityId>,
        page_tokens: Vec<String>,
        authz_approved_items: Vec<bool>,
        page_size: usize,
        decided_in: ListedPage,
    ) -> Self {
        let n_filtered = authz_approved_items
            .iter()
            .map(|allowed| usize::from(!*allowed))
            .sum();
        Self {
            entities,
            entity_ids,
            page_tokens,
            authz_approved: authz_approved_items,
            n_filtered,
            page_size,
            decided_in,
        }
    }

    /// Takes the first `n` approved entities. A full result ends at its last entity's token:
    /// a token holds the id and creation time of its row, so it must not point at a hidden one.
    /// A short result ends at the last row read, hidden or not: use it only as the next cursor.
    #[must_use]
    pub(crate) fn take_n_authz_approved(
        self,
        n: usize,
    ) -> (Vec<Entity>, Vec<EntityId>, Option<String>) {
        let mut entities = Vec::new();
        let mut entity_ids = Vec::new();
        let mut last_token = None;
        let mut rows = self
            .authz_approved
            .into_iter()
            .zip(self.entities)
            .zip(self.entity_ids)
            .zip(self.page_tokens);
        for (((is_approved, entity), id), token) in rows.by_ref() {
            last_token = Some(token);
            if is_approved {
                entities.push(entity);
                entity_ids.push(id);
                if entities.len() == n {
                    break;
                }
            }
        }
        let not_reached = rows.map(|((_, id), _)| id.to_string()).collect();
        self.decided_in.did_not_reach(&not_reached);

        (entities, entity_ids, last_token)
    }

    #[must_use]
    fn is_partial(&self) -> bool {
        self.entities.len() < self.page_size
    }
}

/// Reads and authorizes pages until one is full of allowed entities.
///
/// `fetch_fn` runs in a read transaction that is committed before `authorize_fn` sees the
/// page: an authorizer may read the catalog itself, and a connection held meanwhile lets
/// concurrent lists exhaust the read pool. `fetch_fn` must return fewer rows than asked
/// only at the end of the data.
pub(crate) async fn fetch_until_full_page<'a, Entity, EntityId: Display, Page, C: CatalogStore>(
    page_size: Option<i64>,
    page_token: PageToken,
    catalog_state: C::State,
    mut fetch_fn: impl for<'c> FnMut(
        i64,
        Option<String>,
        &'c mut ReadTransaction<C>,
    ) -> BoxFuture<'c, Result<Page>>,
    mut authorize_fn: impl FnMut(i64, Page) -> BoxFuture<'a, Result<UnfilteredPage<Entity, EntityId>>>,
) -> Result<(Vec<Entity>, Vec<EntityId>, Option<String>)>
// you may feel tempted to change the Vec<String> of page-tokens to Option<String>
// a word of advice: don't, we need to take the nth page-token of the next page when
// we're filling a auth-filtered page. Without a vec, that won't fly.
{
    let page_size = page_size
        .unwrap_or(if matches!(page_token, PageToken::NotSpecified) {
            CONFIG.pagination_size_max.into()
        } else {
            CONFIG.pagination_size_default.into()
        })
        .clamp(1, CONFIG.pagination_size_max.into());
    let page_as_usize: usize = page_size
        .try_into()
        .expect("should be running on at least 32 bit architecture");

    let page_token = page_token.as_option().map(ToString::to_string);
    let page = read_page::<C, _>(&catalog_state, page_size, page_token, &mut fetch_fn).await?;
    let unfiltered_page = authorize_fn(page_size, page).await?;

    // A short read is the end of the data, whether or not some entries were hidden.
    if unfiltered_page.is_partial() {
        let (entities, entity_ids, _) = unfiltered_page.take_n_authz_approved(page_as_usize);
        return Ok((entities, entity_ids, None));
    }

    let (mut entities, mut entity_ids, mut next_page_token) =
        unfiltered_page.take_n_authz_approved(page_as_usize);

    while entities.len() < page_as_usize {
        // Clamped to the maximum: a store never reads more, so a larger refill would look short.
        let refill_size = CONFIG.page_size_or_pagination_default(None);
        let page = read_page::<C, _>(
            &catalog_state,
            refill_size,
            next_page_token.clone(),
            &mut fetch_fn,
        )
        .await?;
        let new_unfiltered_page = authorize_fn(refill_size, page).await?;

        let number_of_requested_items = page_as_usize - entities.len();
        // Only a short read means the end: a refill can be smaller than the gap it fills.
        let refill_was_partial = new_unfiltered_page.is_partial();

        let (more_entities, more_ids, n_page) =
            new_unfiltered_page.take_n_authz_approved(number_of_requested_items);
        let number_of_new_items = more_entities.len();
        entities.extend(more_entities);
        entity_ids.extend(more_ids);

        if number_of_new_items < number_of_requested_items && refill_was_partial {
            next_page_token = None;
            break;
        }
        next_page_token = n_page;
    }

    Ok((entities, entity_ids, next_page_token))
}

async fn read_page<C: CatalogStore, Page>(
    catalog_state: &C::State,
    page_size: i64,
    page_token: Option<String>,
    fetch_fn: &mut impl for<'c> FnMut(
        i64,
        Option<String>,
        &'c mut ReadTransaction<C>,
    ) -> BoxFuture<'c, Result<Page>>,
) -> Result<Page> {
    let mut t = ReadTransaction::<C>::begin(catalog_state.clone()).await?;
    let page = fetch_fn(page_size, page_token, &mut t).await?;
    t.commit().await?;
    Ok(page)
}

#[cfg(test)]
mod tests {
    use super::{ListedPage, UnfilteredPage};

    #[test]
    fn test_full_page_ends_at_token_of_last_approved_entity() {
        let page = UnfilteredPage::new(
            vec!["a", "b", "c"],
            vec![1, 2, 3],
            vec![
                "token-a".to_string(),
                "token-b".to_string(),
                "token-c".to_string(),
            ],
            vec![true, false, true],
            3,
            ListedPage::default(),
        );

        let (entities, ids, token) = page.take_n_authz_approved(1);

        assert_eq!(entities, vec!["a"]);
        assert_eq!(ids, vec![1]);
        assert_eq!(token.as_deref(), Some("token-a"));
    }
}
