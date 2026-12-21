//! The tabular a sign request names. What the read finds picks the record that decides on it,
//! so this resolve runs before the record, and carries a failing read into the record it
//! picks.

use std::sync::Arc;

use lakekeeper_io::{Location, s3::S3Location};

use super::{
    AwaitingAuthorization, FoundOrMissing, GenericTableAtLocationDecisionScope,
    ResolveRequestedObjectsError, Resolved, TableAtLocationDecisionScope,
    TabularAtLocationDecisionScope, TabularDecisionScope, WarehouseDecisionScope,
    read_tabular_at_location, resolve_found_tabular_in_warehouse,
};
use crate::{
    WarehouseId,
    api::iceberg::v1::s3_signer::SignTarget,
    service::{
        BasicTabularInfo, CatalogStore, CatalogTabularOps, GenericTableIdentOrId,
        GenericTabularInfo, SecretStore, State, TableIdent, TableIdentOrId, TableInfo,
        TabularListFlags, ViewOrTableInfo, authz::Authorizer,
    },
};

/// What a sign request found, by the record that decides on it.
#[derive(Debug)]
pub enum SignableTabular {
    /// A table, nothing signable at the location, or a read that failed before a generic
    /// table was found: the table-location record.
    Table(
        Result<AwaitingAuthorization<TableAtLocationDecisionScope>, ResolveRequestedObjectsError>,
    ),
    /// A generic table: the record that names it by `ident`.
    GenericTable {
        ident: TableIdent,
        generic_table: Result<
            AwaitingAuthorization<GenericTableAtLocationDecisionScope>,
            ResolveRequestedObjectsError,
        >,
    },
}

/// The tabular a sign request names in the decided warehouse `warehouse`: by `target`, and by
/// `location`, the first location of the request, where `target` names none whose location
/// `covers_request`. Views are not signable.
pub async fn resolve_signable_tabular<A, C, S>(
    state: &State<A, C, S>,
    warehouse: &WarehouseDecisionScope,
    target: SignTarget,
    location: &Arc<S3Location>,
    covers_request: impl Fn(&Location) -> bool + Send,
) -> SignableTabular
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let warehouse_id = warehouse.warehouse().warehouse_id;
    let found = find_signable(state, warehouse_id, target, location, covers_request).await;
    match found {
        Err(error) => SignableTabular::Table(Err(error)),
        Ok(None) => SignableTabular::Table(Ok(AwaitingAuthorization::missing(
            warehouse_id,
            location.clone(),
        ))),
        Ok(Some(Signable::Table(table))) => {
            let requested = TableIdentOrId::from(table.tabular_ident.clone());
            let table = resolve_at_location(state, warehouse, requested, table, location).await;
            SignableTabular::Table(table)
        }
        Ok(Some(Signable::GenericTable(generic_table))) => {
            let ident = generic_table.tabular_ident.clone();
            let requested = GenericTableIdentOrId::from(ident.clone());
            let generic_table =
                resolve_at_location(state, warehouse, requested, generic_table, location).await;
            SignableTabular::GenericTable {
                ident,
                generic_table,
            }
        }
    }
}

/// A tabular the signer can sign requests for.
enum Signable {
    Table(TableInfo),
    GenericTable(GenericTabularInfo),
}

impl Signable {
    fn from_view_or_table(info: ViewOrTableInfo) -> Option<Self> {
        match info {
            ViewOrTableInfo::Table(info) => Some(Self::Table(info)),
            ViewOrTableInfo::GenericTable(info) => Some(Self::GenericTable(info)),
            ViewOrTableInfo::View(info) => {
                tracing::warn!(
                    "Signer resolved view {} at location {}, but views are not supported for signing",
                    info.tabular_id,
                    info.location
                );
                None
            }
        }
    }

    fn location(&self) -> &Location {
        match self {
            Self::Table(info) => &info.location,
            Self::GenericTable(info) => &info.location,
        }
    }

    fn tabular_id(&self) -> uuid::Uuid {
        match self {
            Self::Table(info) => *info.tabular_id,
            Self::GenericTable(info) => *info.tabular_id,
        }
    }
}

/// How the request named the tabular. Only affects how a location mismatch is reported.
#[derive(Clone, Copy)]
enum Addressing {
    /// Lakekeeper's `tabular-id` route, where a mismatch has one known cause.
    TabularId,
    /// The spec's per-table route.
    TableName,
}

impl Addressing {
    fn as_str(self) -> &'static str {
        match self {
            Self::TabularId => "tabular-id",
            Self::TableName => "table-name",
        }
    }
}

/// The tabular `target` names if its location `covers_request`, otherwise the tabular at
/// `location`.
async fn find_signable<A, C, S>(
    state: &State<A, C, S>,
    warehouse_id: WarehouseId,
    target: SignTarget,
    location: &S3Location,
    covers_request: impl Fn(&Location) -> bool + Send,
) -> Result<Option<Signable>, ResolveRequestedObjectsError>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
{
    let named = match target {
        SignTarget::FromRequestUri => None,
        // The route carries a bare UUID, so the id is read across all tabular types.
        SignTarget::TabularId(tabular_id) => C::get_tabular_info_by_uuid(
            warehouse_id,
            tabular_id,
            // we were able to resolve the tabular to an id so we know it is not deleted
            TabularListFlags::active_and_staged(),
            state.catalog.clone(),
        )
        .await?
        .and_then(Signable::from_view_or_table)
        .map(|signable| (signable, Addressing::TabularId)),
        // The table is used as this read returns it, so its name keeps the case of the
        // request, as on every route by name.
        SignTarget::Table(table) => C::get_table_info(
            warehouse_id,
            *table,
            TabularListFlags::active_and_staged(),
            state.catalog.clone(),
        )
        .await?
        .map(|table| (Signable::Table(table), Addressing::TableName)),
    };

    if let Some((signable, addressing)) = named {
        if covers_request(signable.location()) {
            return Ok(Some(signable));
        }

        // The name resolved, but its location does not cover the request URI. Fall back to a
        // location based lookup; the request may still be legitimate for another tabular.
        //
        // Up to version 0.9.1 pyiceberg had a bug that did not allow table specific signer URIs.
        // Instead the first URI of the first sign call would be used for subsequent calls in the
        // same runtime too. This is fixed in 0.9.2 onward:
        // https://github.com/apache/iceberg-python/pull/2005
        // The fallback exists for that bug and will be removed in a future version of Lakekeeper,
        // so only the route that bug hits names it — the per-table route reaches this line for
        // other reasons and must not accuse the client of it.
        let hint = match addressing {
            Addressing::TabularId => {
                " This is a bug in the query engine. When using PyIceberg, please update to versions > 0.9.1"
            }
            Addressing::TableName => "",
        };
        tracing::warn!(
            addressing = addressing.as_str(),
            "Received a tabular specific sign request for tabular {} with a location {} that does not cover the request location {location}. Falling back to location based lookup.{hint}",
            signable.tabular_id(),
            signable.location(),
        );
    }

    let at_location = read_tabular_at_location(
        state,
        warehouse_id,
        location.location(),
        // spark iceberg drops the table and then checks for existence of metadata files
        // which in turn needs to sign HEAD requests for files reachable from the
        // dropped table.
        TabularListFlags::all(),
    )
    .await?;
    Ok(at_location.and_then(Signable::from_view_or_table))
}

/// The scope of `tabular`, which the request found at `location` in the warehouse of
/// `warehouse`, with its namespace. A missing namespace answers like no tabular at the
/// location.
async fn resolve_at_location<A, C, S, T, I>(
    state: &State<A, C, S>,
    warehouse: &WarehouseDecisionScope,
    requested: I,
    tabular: T,
    location: &Arc<S3Location>,
) -> Resolved<TabularAtLocationDecisionScope<TabularDecisionScope<T, I>>>
where
    A: Authorizer + Clone,
    C: CatalogStore,
    S: SecretStore,
    T: BasicTabularInfo,
    I: Clone + std::fmt::Debug + Send + Sync,
{
    let tabular = resolve_found_tabular_in_warehouse(state, warehouse, requested, tabular).await?;
    Ok(match tabular.open_for_decision() {
        FoundOrMissing::Found(scope) => {
            TabularAtLocationDecisionScope::new(scope, location.clone()).into()
        }
        FoundOrMissing::Missing(missing) => {
            AwaitingAuthorization::from_missing(missing.map_requested(|_| location.clone()))
        }
    })
}
