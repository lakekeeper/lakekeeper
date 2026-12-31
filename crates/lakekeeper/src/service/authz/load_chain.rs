//! The decision on a load of a table, view or generic table: `loadTable`, `loadView`, the
//! loads of a generic table and the credential routes.
//!
//! A load passes through its load chain: the views of its `referenced-by` list in chain
//! order, then the target. [`decide_load_chain`] decides each entry for the principal that
//! runs the view before it: the caller, or the owner after a DEFINER view. The first refused
//! view answers; with none refused, a missing entry or a target the principal cannot see
//! answers "not found". Each kind of tabular can be the target: [`TableKind`], [`ViewKind`]
//! and [`GenericTableKind`] implement [`LoadChainTarget`].

use std::collections::HashMap;

use iceberg::TableIdent;

use crate::{
    WarehouseId,
    api::RequestMetadata,
    config::SecurityModel,
    server::tables::definer_owner_user_id,
    service::{
        GenericTabularInfo, NamespaceHierarchy, NamespaceId, NamespaceWithParent,
        ResolvedWarehouse, TableInfo, UnexpectedTabularInResponse, ViewInfo, ViewOrTableInfo,
        authz::{
            AuthZCannotSeeView, AuthZError, Authorizer, AuthzBadRequest, CatalogGenericTableAction,
            CatalogTableAction, CatalogViewAction, IsAllowedActionError, UserOrRole,
            access_check::ActingPrincipal,
            refusal_on,
            tabular::{
                GenericTableKind, TableKind, TabularKind, ViewKind, are_allowed_tabular_actions,
            },
        },
        events::context::EntityType,
        requested_objects::{
            AwaitingAuthorization, FoundOrMissing, LoadChain, LoadChainEnd, TabularDecisionScope,
            TagsOfRequestedObjects,
        },
        storage::StoragePermissions,
    },
};

/// What a load decides on a target of one kind, the target as `I`. The decisions that every
/// kind of tabular shares come from [`TabularKind`].
pub(super) trait LoadChainTarget<A: Authorizer, I>:
    TabularKind<
        A,
        I,
        Requested: From<TableIdent>,
        RequireError: From<UnexpectedTabularInResponse> + Into<AuthZError>,
    >
{
    /// What a load returns with the target: the storage permissions for a table.
    type Output;

    /// The actions asked on the target, in this order.
    fn actions() -> Vec<Self::Action>;

    /// The target from a loaded tabular; `None` for another kind.
    fn from_info(info: ViewOrTableInfo) -> Option<I>;

    /// What a load returns for a target the principal can see: each of [`Self::actions`]
    /// with its decision.
    fn output(decided: &[(Self::Action, bool)]) -> Self::Output;
}

/// Whether `decided` allows `action`. An action that was not asked is refused.
pub(super) fn allowed<Action: PartialEq>(decided: &[(Action, bool)], action: &Action) -> bool {
    decided
        .iter()
        .any(|(asked, allowed)| asked == action && *allowed)
}

/// A table as the target of a load: its read and write decisions set the storage
/// permissions.
impl<A: Authorizer> LoadChainTarget<A, TableInfo> for TableKind {
    type Output = Option<StoragePermissions>;

    fn actions() -> Vec<A::TableAction> {
        [
            CatalogTableAction::GetMetadata,
            CatalogTableAction::ReadData,
            CatalogTableAction::WriteData,
        ]
        .map(Into::into)
        .to_vec()
    }

    fn from_info(info: ViewOrTableInfo) -> Option<TableInfo> {
        info.into_table_info()
    }

    fn output(decided: &[(A::TableAction, bool)]) -> Option<StoragePermissions> {
        StoragePermissions::from_data_privileges(
            allowed(decided, &CatalogTableAction::ReadData.into()),
            allowed(decided, &CatalogTableAction::WriteData.into()),
        )
    }
}

/// A view as the target of a load. A load reads the definition and runs nothing, so only
/// whether the principal can see the view is asked.
impl<A: Authorizer> LoadChainTarget<A, ViewInfo> for ViewKind {
    type Output = ();

    fn actions() -> Vec<A::ViewAction> {
        vec![CatalogViewAction::GetMetadata.into()]
    }

    fn from_info(info: ViewOrTableInfo) -> Option<ViewInfo> {
        info.into_view_info()
    }

    fn output(_: &[(A::ViewAction, bool)]) {}
}

/// A generic table as the target of a load: its read and write decisions set the storage
/// permissions.
impl<A: Authorizer> LoadChainTarget<A, GenericTabularInfo> for GenericTableKind {
    type Output = Option<StoragePermissions>;

    fn actions() -> Vec<A::GenericTableAction> {
        [
            CatalogGenericTableAction::GetMetadata,
            CatalogGenericTableAction::ReadData,
            CatalogGenericTableAction::WriteData,
        ]
        .map(Into::into)
        .to_vec()
    }

    fn from_info(info: ViewOrTableInfo) -> Option<GenericTabularInfo> {
        info.into_generic_table_info()
    }

    fn output(decided: &[(A::GenericTableAction, bool)]) -> Option<StoragePermissions> {
        StoragePermissions::from_data_privileges(
            allowed(decided, &CatalogGenericTableAction::ReadData.into()),
            allowed(decided, &CatalogGenericTableAction::WriteData.into()),
        )
    }
}

/// An entry of a load chain, a referencing view or the target, with its namespace and the
/// principal it is decided for.
#[derive(Debug)]
struct LoadChainEntry<I> {
    info: I,
    namespace: NamespaceHierarchy,
    principal: ActingPrincipal,
}

/// Decides a load through `chain` of a target of kind `K`. The first refused view answers
/// "view not found". With none refused, a view whose owner cannot be read answers with that
/// error, and a missing entry or a target the principal cannot see answers "not found". A
/// refused or missing view is the entity that failed, unless its warehouse or namespace is.
/// Otherwise the target's scope returns, with the [`LoadChainTarget::output`] of its
/// decisions.
pub(super) async fn decide_load_chain<K, A, I>(
    authorizer: &A,
    metadata: &RequestMetadata,
    chain: AwaitingAuthorization<LoadChain>,
) -> Result<(TabularDecisionScope<I, K::Requested>, K::Output), AuthZError>
where
    K: LoadChainTarget<A, I>,
    A: Authorizer,
    I: Sync,
{
    let chain = match chain.open_for_decision() {
        FoundOrMissing::Found(chain) => chain,
        FoundOrMissing::Missing(missing) => {
            return Err(K::not_found(missing.map_requested(Into::into)).into());
        }
    };
    let (warehouse, namespaces, views, end, requested_target, tags) = chain.into_parts();
    let warehouse_id = warehouse.warehouse_id;
    let (views, target_principal) = with_acting_principals(views, metadata);
    // The target, or the answer for the view whose owner cannot be read, or for the missing
    // entry the chain ends at.
    let target = match (target_principal, end) {
        (Err(owner_error), _) => Err(owner_error),
        (Ok(principal), LoadChainEnd::Target { target, namespace }) => {
            let info = K::from_info(target).ok_or_else(|| -> AuthZError {
                let unexpected = UnexpectedTabularInResponse::new().append_detail(format!(
                    "Load chain target {requested_target} is of an unexpected kind"
                ));
                K::RequireError::from(unexpected).into()
            })?;
            Ok(LoadChainEntry {
                info,
                namespace,
                principal,
            })
        }
        (Ok(_), LoadChainEnd::MissingView(missing)) => {
            let missing = AuthZCannotSeeView::new_missing(missing.map_requested(Into::into));
            Err(refusal_on(EntityType::View, missing.into()))
        }
        (Ok(_), LoadChainEnd::MissingTarget(missing)) => {
            Err(K::not_found(missing.map_requested(Into::into)).into())
        }
    };

    let decisions = are_allowed_load_chain_actions::<K, A, I>(
        authorizer,
        metadata,
        &warehouse,
        &namespaces,
        &views,
        target.as_ref().ok(),
        &tags,
    )
    .await?;
    if let Some(refusal) = first_view_refusal(warehouse_id, &views, &decisions.views) {
        return Err(refusal_on(EntityType::View, refusal.into()));
    }
    let target = target?;
    if !allowed(&decisions.target, &K::can_see()) {
        let hidden = K::hidden(
            warehouse_id,
            requested_target.into(),
            target.principal.is_delegated_execution,
        );
        return Err(hidden.into());
    }
    let output = K::output(&decisions.target);
    let scope = TabularDecisionScope::new(
        warehouse,
        target.namespace,
        target.info,
        requested_target.into(),
    )
    .with_tags(tags);
    Ok((scope, output))
}

/// The `IdP` of the request's token, which DEFINER owners are named in.
fn token_idp_id(metadata: &RequestMetadata) -> Option<&str> {
    metadata
        .authentication()
        .and_then(|authentication| authentication.subject().idp_id())
}

/// The referencing views of a load chain, each with the principal it is decided for, and
/// the principal the target is decided for.
///
/// Each entry is decided for the principal that runs the view before it; the first entry
/// for the caller. A DEFINER view runs as its owner. An INVOKER view runs as the caller,
/// also below a DEFINER view, so the owner's rights end at it (`PostgreSQL`'s
/// `security_invoker` rule).
///
/// A view whose owner cannot be read ends the entries: it is decided for the principal before
/// it, and its error takes the place of the target's principal.
fn with_acting_principals(
    views: Vec<(ViewInfo, NamespaceHierarchy)>,
    metadata: &RequestMetadata,
) -> (
    Vec<LoadChainEntry<ViewInfo>>,
    Result<ActingPrincipal, AuthZError>,
) {
    let mut principal = ActingPrincipal::caller();
    let mut entries = Vec::with_capacity(views.len());
    for (info, namespace) in views {
        let next = principal_running_below(&info, metadata);
        entries.push(LoadChainEntry {
            info,
            namespace,
            principal,
        });
        match next {
            Ok(next) => principal = next,
            Err(error) => return (entries, Err(error)),
        }
    }
    (entries, Ok(principal))
}

/// The principal that runs what `view` references: its owner for a DEFINER view, the caller
/// for an INVOKER view.
fn principal_running_below(
    view: &ViewInfo,
    metadata: &RequestMetadata,
) -> Result<ActingPrincipal, AuthZError> {
    let security_model = metadata
        .engines()
        .determine_security_model(&view.properties)
        .map_err(|e| AuthzBadRequest::new(e.to_string()))?;
    Ok(match security_model {
        SecurityModel::Invoker => ActingPrincipal::caller(),
        SecurityModel::Definer(owner) => {
            let owner = definer_owner_user_id(token_idp_id(metadata), &owner)?;
            ActingPrincipal::definer_view_owner(UserOrRole::User(owner))
        }
    })
}

/// The decisions on a load chain.
struct LoadChainDecisions<Action> {
    /// The decisions on each referencing view, in chain order, up to the round that refused
    /// one.
    views: Vec<ReferencingViewDecisions>,
    /// Each action on the target with its decision; empty if the target is missing, was not
    /// asked, or a view of its round was refused.
    target: Vec<(Action, bool)>,
}

/// The decisions on one referencing view of a load chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReferencingViewDecisions {
    /// `GetMetadata`: whether the principal can see the view.
    can_see: bool,
    /// `Select`: whether the principal may read data through the view.
    can_select: bool,
}

impl ReferencingViewDecisions {
    fn is_refused(self) -> bool {
        !(self.can_see && self.can_select)
    }
}

/// One round of a load chain: a run of consecutive referencing views decided for the same
/// principal, and the target if it is decided for that principal too.
struct LoadChainRound<'c, I> {
    views: &'c [LoadChainEntry<ViewInfo>],
    target: Option<&'c LoadChainEntry<I>>,
}

/// Decides the actions of a load chain one [`LoadChainRound`] at a time, in chain order.
///
/// A round that refuses a view ends the load, so later rounds are not asked: a refused
/// caller never causes a lookup of a DEFINER owner. A chain without DEFINER views is one
/// round.
async fn are_allowed_load_chain_actions<K, A, I>(
    authorizer: &A,
    metadata: &RequestMetadata,
    warehouse: &ResolvedWarehouse,
    namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
    views: &[LoadChainEntry<ViewInfo>],
    target: Option<&LoadChainEntry<I>>,
    tags: &TagsOfRequestedObjects,
) -> Result<LoadChainDecisions<K::Action>, IsAllowedActionError>
where
    K: LoadChainTarget<A, I>,
    A: Authorizer,
    I: Sync,
{
    let mut rounds: Vec<LoadChainRound<'_, I>> = views
        .chunk_by(|a, b| a.principal == b.principal)
        .map(|views| LoadChainRound {
            views,
            target: None,
        })
        .collect();
    if let Some(target) = target {
        match rounds.last_mut() {
            Some(round) if round.views[0].principal == target.principal => {
                round.target = Some(target);
            }
            _ => rounds.push(LoadChainRound {
                views: &[],
                target: Some(target),
            }),
        }
    }

    let target_actions = K::actions();
    let mut decisions = LoadChainDecisions {
        views: Vec::with_capacity(views.len()),
        target: Vec::new(),
    };
    for LoadChainRound { views, target } in rounds {
        let target_checks = target
            .map(|target| {
                target_actions
                    .iter()
                    .map(|action| {
                        (
                            &target.namespace.namespace,
                            &target.info,
                            action.clone(),
                            target.principal.clone(),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();
        // Asked at the same time; a refused view answers before an error on the target.
        let (view_decisions, target_allowed) = tokio::join!(
            are_allowed_referencing_views(authorizer, metadata, warehouse, namespaces, views, tags),
            are_allowed_tabular_actions::<K, A, I>(
                authorizer,
                metadata,
                warehouse,
                namespaces,
                target_checks,
                tags,
            ),
        );
        let view_decisions = view_decisions?;
        let refused = view_decisions
            .iter()
            .copied()
            .any(ReferencingViewDecisions::is_refused);
        decisions.views.extend(view_decisions);
        if refused {
            break;
        }
        decisions.target.extend(
            target_actions
                .iter()
                .cloned()
                .zip(target_allowed?.into_iter().map(|decision| decision.allowed)),
        );
    }
    Ok(decisions)
}

/// The decisions on `views`, for the principal they share: whether it can see each view, and
/// whether it may select through it. `Select` is the action that reads data through a view.
async fn are_allowed_referencing_views<A: Authorizer>(
    authorizer: &A,
    metadata: &RequestMetadata,
    warehouse: &ResolvedWarehouse,
    namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
    views: &[LoadChainEntry<ViewInfo>],
    tags: &TagsOfRequestedObjects,
) -> Result<Vec<ReferencingViewDecisions>, IsAllowedActionError> {
    let checks = views
        .iter()
        .flat_map(|view| {
            [CatalogViewAction::GetMetadata, CatalogViewAction::Select].map(|action| {
                (
                    &view.namespace.namespace,
                    &view.info,
                    A::ViewAction::from(action),
                    view.principal.clone(),
                )
            })
        })
        .collect();
    let decisions = are_allowed_tabular_actions::<ViewKind, A, ViewInfo>(
        authorizer, metadata, warehouse, namespaces, checks, tags,
    )
    .await?;
    Ok(decisions
        .as_chunks::<2>()
        .0
        .iter()
        .map(|[can_see, can_select]| ReferencingViewDecisions {
            can_see: can_see.allowed,
            can_select: can_select.allowed,
        })
        .collect())
}

/// "View not found" for the first of `views` that `decisions` refuse, if one is refused.
fn first_view_refusal(
    warehouse_id: WarehouseId,
    views: &[LoadChainEntry<ViewInfo>],
    decisions: &[ReferencingViewDecisions],
) -> Option<AuthZCannotSeeView> {
    let (view, _) = views
        .iter()
        .zip(decisions)
        .find(|(_, decisions)| decisions.is_refused())?;
    Some(
        AuthZCannotSeeView::new_forbidden(warehouse_id, view.info.requested_ident.clone())
            .with_delegated_execution(view.principal.is_delegated_execution),
    )
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use AuthorizationFailureReason::{
        CannotSeeResource, InternalCatalogError, InvalidRequestData, ResourceNotFound,
    };
    use iceberg::NamespaceIdent;

    use super::*;
    use crate::{
        config::{MatchedEngines, TrinoEngineConfig, TrustedEngine},
        service::{
            BasicTabularInfo as _, ResolvedWarehouse, TableIdentOrId, UserId,
            authz::{
                DecisionConsistency,
                tests::{HidingAuthorizer, RecordedTabularCheck},
            },
            events::{
                AuthorizationFailureReason, AuthorizationFailureSource as _, context::EntityType,
            },
            requested_objects::{MissingObject, TableDecisionScope},
        },
    };

    const OWNER_PROPERTY: &str = "trino.owner";
    const VIEW_ACTIONS: [&str; 2] = ["GetMetadata", "Select"];
    const TABLE_ACTIONS: [&str; 3] = ["GetMetadata", "ReadData", "WriteData"];

    fn user(name: &str) -> UserOrRole {
        UserOrRole::User(UserId::new_unchecked("test", name))
    }

    /// The caller, through a trusted engine that names the owner of a DEFINER view in
    /// [`OWNER_PROPERTY`].
    fn caller() -> RequestMetadata {
        let mut metadata = RequestMetadata::test_user(UserId::new_unchecked("test", "caller"));
        metadata.set_engines(MatchedEngines::single(TrustedEngine::Trino(
            TrinoEngineConfig {
                owner_property: OWNER_PROPERTY.to_string(),
                identities: HashMap::new(),
            },
        )));
        metadata
    }

    /// A load chain to `target` through one view per entry of `owners`: `owners[i]` makes
    /// view `i` a DEFINER view owned by that principal.
    struct Chain {
        warehouse_id: WarehouseId,
        views: Vec<ViewInfo>,
        target: ViewOrTableInfo,
    }

    impl Chain {
        fn new(owners: &[Option<&str>], target: impl Into<ViewOrTableInfo>) -> Self {
            let target = target.into();
            let warehouse_id = target.warehouse_id();
            let views = owners
                .iter()
                .map(|owner| {
                    let mut view = ViewInfo::new_random(warehouse_id);
                    if let Some(owner) = owner {
                        view.properties
                            .insert(OWNER_PROPERTY.to_string(), (*owner).to_string());
                    }
                    view
                })
                .collect();
            Self {
                warehouse_id,
                views,
                target,
            }
        }

        fn to_table(owners: &[Option<&str>]) -> Self {
            Self::new(owners, TableInfo::new_random(WarehouseId::new_random()))
        }

        /// The resolved chain, which ends in `end`, or at its target.
        fn resolved(&self, end: Option<LoadChainEnd>) -> AwaitingAuthorization<LoadChain> {
            let namespace =
                |namespace_id| NamespaceHierarchy::new_with_id(self.warehouse_id, namespace_id);
            let views: Vec<_> = self
                .views
                .iter()
                .map(|view| (view.clone(), namespace(view.namespace_id)))
                .collect();
            let target_namespace = namespace(self.target.namespace_id());
            let namespaces = views
                .iter()
                .map(|(_, namespace)| namespace)
                .chain([&target_namespace])
                .map(|namespace| {
                    let namespace = namespace.namespace.clone();
                    (namespace.namespace_id(), namespace)
                })
                .collect();
            let end = end.unwrap_or(LoadChainEnd::Target {
                target: self.target.clone(),
                namespace: target_namespace,
            });
            LoadChain::new_for_tests(
                Arc::new(ResolvedWarehouse::new_with_id(self.warehouse_id)),
                namespaces,
                views,
                end,
                self.target.requested_tabular_ident().clone(),
            )
            .into()
        }

        /// The chain's target as missing.
        fn missing_target(&self) -> LoadChainEnd {
            let target = self.target.requested_tabular_ident().clone();
            LoadChainEnd::MissingTarget(MissingObject::new(self.warehouse_id, target, None))
        }

        fn view_key(&self, i: usize) -> String {
            format!("view:{}/{}", self.warehouse_id, self.views[i].tabular_id)
        }

        fn target_key(&self) -> String {
            let (kind, id) = match &self.target {
                ViewOrTableInfo::Table(info) => ("table", info.tabular_id.to_string()),
                ViewOrTableInfo::View(info) => ("view", info.tabular_id.to_string()),
                ViewOrTableInfo::GenericTable(info) => {
                    ("generic_table", info.tabular_id.to_string())
                }
            };
            format!("{kind}:{}/{id}", self.warehouse_id)
        }
    }

    async fn load_table(
        authz: &HidingAuthorizer,
        chain: AwaitingAuthorization<LoadChain>,
    ) -> Result<(TableDecisionScope, Option<StoragePermissions>), AuthZError> {
        decide_load_chain::<TableKind, _, TableInfo>(authz, &caller(), chain).await
    }

    /// The client's status, error type and stack, and the reason and missing parent its record
    /// carries.
    fn answer(
        error: AuthZError,
    ) -> (
        u16,
        String,
        Vec<String>,
        AuthorizationFailureReason,
        Option<EntityType>,
    ) {
        let reason = error.to_failure_reason();
        let missing_parent = error.failure_entity_type();
        let model = error.into_error_model();
        (
            model.code,
            model.r#type,
            model.stack,
            reason,
            missing_parent,
        )
    }

    fn checks(object: &str, actions: &[&str], owner: Option<&str>) -> Vec<RecordedTabularCheck> {
        actions
            .iter()
            .map(|action| RecordedTabularCheck {
                object: object.to_string(),
                action: (*action).to_string(),
                user: owner.map(user),
                is_delegated_execution: owner.is_some(),
                consistency: DecisionConsistency::Eventual,
            })
            .collect()
    }

    #[tokio::test]
    async fn test_an_allowed_table_returns_its_scope_and_storage_permissions() {
        let chain = Chain::to_table(&[None]);

        let (table, storage_permissions) =
            load_table(&HidingAuthorizer::new(), chain.resolved(None))
                .await
                .unwrap();

        assert_eq!(ViewOrTableInfo::from(table.tabular().clone()), chain.target);
        assert_eq!(
            table.requested(),
            &TableIdentOrId::from(chain.target.requested_tabular_ident().clone())
        );
        assert_eq!(table.warehouse().warehouse_id, chain.warehouse_id);
        assert_eq!(
            storage_permissions,
            Some(StoragePermissions::ReadWriteDelete)
        );
    }

    /// The read and write decisions on the table set the storage permissions. Write
    /// credentials can read, so write without read vends nothing.
    #[tokio::test]
    async fn test_the_read_and_write_decisions_set_the_storage_permissions() {
        let cases = [
            (vec![], Some(StoragePermissions::ReadWriteDelete)),
            (vec!["table:WriteData"], Some(StoragePermissions::Read)),
            (vec!["table:ReadData"], None),
            (vec!["table:ReadData", "table:WriteData"], None),
        ];
        for (blocked, expected) in cases {
            let chain = Chain::to_table(&[]);
            let authz = HidingAuthorizer::new();
            for action in &blocked {
                authz.block_action(action);
            }

            let (_, storage_permissions) = load_table(&authz, chain.resolved(None)).await.unwrap();

            assert_eq!(storage_permissions, expected, "blocked: {blocked:?}");
        }
    }

    #[tokio::test]
    async fn test_a_hidden_target_answers_not_found() {
        let chain = Chain::to_table(&[]);
        let authz = HidingAuthorizer::new();
        authz.hide(&chain.target_key());

        let error = load_table(&authz, chain.resolved(None)).await.unwrap_err();

        assert_eq!(
            answer(error),
            (
                404,
                "NoSuchTableException".to_string(),
                vec![],
                CannotSeeResource,
                None
            )
        );
    }

    /// The chain is decided in chain order: a refused view answers before a missing target
    /// behind it. With no view refused, the missing target answers.
    #[tokio::test]
    async fn test_a_refused_view_answers_before_a_missing_target() {
        let chain = Chain::to_table(&[None]);
        let authz = HidingAuthorizer::new();
        authz.hide(&chain.view_key(0));

        let error = load_table(&authz, chain.resolved(Some(chain.missing_target())))
            .await
            .unwrap_err();
        assert_eq!(
            answer(error),
            (
                404,
                "NoSuchViewException".to_string(),
                vec![],
                CannotSeeResource,
                Some(EntityType::View)
            )
        );

        let error = load_table(
            &HidingAuthorizer::new(),
            chain.resolved(Some(chain.missing_target())),
        )
        .await
        .unwrap_err();
        assert_eq!(
            answer(error),
            (
                404,
                "NoSuchTableException".to_string(),
                vec![],
                ResourceNotFound,
                None
            )
        );
    }

    /// The views and the target of a round are asked at the same time: a refused view answers
    /// "view not found" also when the check of the target fails.
    #[tokio::test]
    async fn test_a_refused_view_answers_before_an_error_on_the_target() {
        let chain = Chain::to_table(&[None]);
        let authz = HidingAuthorizer::new();
        authz.hide(&chain.view_key(0));
        authz.fail_table_checks();

        let error = load_table(&authz, chain.resolved(None)).await.unwrap_err();
        assert_eq!(
            answer(error),
            (
                404,
                "NoSuchViewException".to_string(),
                vec![],
                CannotSeeResource,
                Some(EntityType::View)
            )
        );
    }

    /// A DEFINER view whose owner cannot be read ends the chain after it. The views up to it
    /// are decided first: one the caller may not see answers "view not found", so the owner of
    /// a hidden view is not disclosed. With none refused, the owner's error answers, also when
    /// a view behind it is hidden: that view is not decided.
    #[tokio::test]
    async fn test_a_view_whose_owner_cannot_be_read_answers_after_the_views_up_to_it() {
        let owner_error = (403, "AuthzBadRequest", InvalidRequestData);
        let chain = Chain::to_table(&[None, Some("")]);
        let error = load_table(&HidingAuthorizer::new(), chain.resolved(None))
            .await
            .unwrap_err();
        let (code, error_type, _, reason, _) = answer(error);
        assert_eq!((code, error_type.as_str(), reason), owner_error);

        for i in 0..2 {
            let authz = HidingAuthorizer::new();
            authz.hide(&chain.view_key(i));
            let error = load_table(&authz, chain.resolved(None)).await.unwrap_err();
            assert_eq!(
                answer(error),
                (
                    404,
                    "NoSuchViewException".to_string(),
                    vec![],
                    CannotSeeResource,
                    Some(EntityType::View)
                ),
                "view {i}"
            );
        }

        let chain = Chain::to_table(&[Some(""), None]);
        let authz = HidingAuthorizer::new();
        authz.hide(&chain.view_key(1));
        let error = load_table(&authz, chain.resolved(None)).await.unwrap_err();
        let (code, error_type, _, reason, _) = answer(error);
        assert_eq!((code, error_type.as_str(), reason), owner_error);
    }

    /// A missing view answers "view not found" when no view before it is refused. The record
    /// names its missing parent, or the view if its parents exist.
    #[tokio::test]
    async fn test_a_missing_view_answers_when_no_view_before_it_is_refused() {
        let chain = Chain::to_table(&[None]);
        let view = TableIdent::new(NamespaceIdent::new("missing_ns".to_string()), "v".into());

        // (the missing parent of the view, the entity that failed)
        let cases = [
            (Some(EntityType::Namespace), EntityType::Namespace),
            (None, EntityType::View),
        ];
        for (missing_parent, failed) in cases {
            let missing = MissingObject::new(chain.warehouse_id, view.clone(), missing_parent);
            let error = load_table(
                &HidingAuthorizer::new(),
                chain.resolved(Some(LoadChainEnd::MissingView(missing))),
            )
            .await
            .unwrap_err();

            assert_eq!(
                answer(error),
                (
                    404,
                    "NoSuchViewException".to_string(),
                    vec![],
                    ResourceNotFound,
                    Some(failed)
                ),
                "missing parent: {missing_parent:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_a_missing_warehouse_answers_not_found_for_the_target() {
        let chain = Chain::to_table(&[None]);
        let missing = AwaitingAuthorization::<LoadChain>::missing_parent(
            EntityType::Warehouse,
            chain.warehouse_id,
            chain.target.requested_tabular_ident().clone(),
        );

        let error = load_table(&HidingAuthorizer::new(), missing)
            .await
            .unwrap_err();

        assert_eq!(
            answer(error),
            (
                404,
                "NoSuchTableException".to_string(),
                vec![],
                ResourceNotFound,
                Some(EntityType::Warehouse)
            )
        );
    }

    #[tokio::test]
    async fn test_a_target_of_an_unexpected_kind_is_an_internal_error() {
        let chain = Chain::new(&[None], ViewInfo::new_random(WarehouseId::new_random()));
        let authz = HidingAuthorizer::new();

        let error = load_table(&authz, chain.resolved(None)).await.unwrap_err();

        let (code, error_type, stack, reason, _) = answer(error);
        assert_eq!(
            (code, error_type.as_str(), reason),
            (500, "UnexpectedTabularInResponse", InternalCatalogError)
        );
        assert_eq!(
            stack,
            vec![format!(
                "Load chain target {} is of an unexpected kind",
                chain.target.requested_tabular_ident()
            )]
        );
        assert_eq!(authz.tabular_checks(), Vec::<Vec<_>>::new());
    }

    /// A view refused in the first round ends the load: the owner of the DEFINER view is never
    /// asked, even one whose lookup would fail.
    #[tokio::test]
    async fn test_a_view_refused_in_the_first_round_leaves_the_later_rounds_unasked() {
        let chain = Chain::to_table(&[Some("owner")]);
        let authz = HidingAuthorizer::new();
        authz.fail_tabular_checks_for_user(&user("owner"));
        authz.hide_for_user(&user("caller"), &chain.view_key(0));

        let error = load_table(&authz, chain.resolved(None)).await.unwrap_err();

        assert_eq!(
            answer(error),
            (
                404,
                "NoSuchViewException".to_string(),
                vec![],
                CannotSeeResource,
                Some(EntityType::View)
            )
        );
        assert_eq!(
            authz.tabular_checks(),
            vec![checks(&chain.view_key(0), &VIEW_ACTIONS, None)]
        );
    }

    /// DEFINER(`owner`) → INVOKER → table: the INVOKER view is decided for the owner, and the
    /// table for the caller again, whom it is hidden from.
    #[tokio::test]
    async fn test_an_invoker_view_below_a_definer_view_is_decided_for_the_caller_again() {
        let chain = Chain::to_table(&[Some("owner"), None]);
        let authz = HidingAuthorizer::new();
        authz.hide_for_user(&user("caller"), &chain.target_key());

        let error = load_table(&authz, chain.resolved(None)).await.unwrap_err();

        assert_eq!(
            answer(error),
            (
                404,
                "NoSuchTableException".to_string(),
                vec![],
                CannotSeeResource,
                None
            )
        );
        assert_eq!(
            authz.tabular_checks(),
            vec![
                checks(&chain.view_key(0), &VIEW_ACTIONS, None),
                checks(&chain.view_key(1), &VIEW_ACTIONS, Some("owner")),
                checks(&chain.target_key(), &TABLE_ACTIONS, None),
            ]
        );
    }

    /// The owner of a DEFINER view decides the target; the refusal says so.
    #[tokio::test]
    async fn test_a_target_hidden_from_the_owner_answers_for_delegated_execution() {
        let chain = Chain::to_table(&[Some("owner")]);
        let authz = HidingAuthorizer::new();
        authz.hide_for_user(&user("owner"), &chain.target_key());

        let error = load_table(&authz, chain.resolved(None)).await.unwrap_err();

        assert_eq!(
            answer(error),
            (
                404,
                "NoSuchTableException".to_string(),
                vec!["Access denied during delegated execution via DEFINER view chain".to_string()],
                CannotSeeResource,
                None
            )
        );
    }

    /// A DEFINER view owned by the caller hands over to the caller in delegated execution,
    /// which is decided in a round of its own.
    #[tokio::test]
    async fn test_a_definer_view_owned_by_the_caller_starts_a_round_of_its_own() {
        let chain = Chain::to_table(&[Some("caller")]);
        let authz = HidingAuthorizer::new();

        load_table(&authz, chain.resolved(None)).await.unwrap();

        let delegated_to_caller = TABLE_ACTIONS
            .map(|action| RecordedTabularCheck {
                object: chain.target_key(),
                action: action.to_string(),
                user: None,
                is_delegated_execution: true,
                consistency: DecisionConsistency::Eventual,
            })
            .to_vec();
        assert_eq!(
            authz.tabular_checks(),
            vec![
                checks(&chain.view_key(0), &VIEW_ACTIONS, None),
                delegated_to_caller,
            ]
        );
    }

    /// Views and a target decided for the same principal are one round: one call for the
    /// views and one for the target, at the same time.
    #[tokio::test]
    async fn test_a_chain_without_definer_views_is_one_round() {
        let chain = Chain::to_table(&[None, None]);
        let authz = HidingAuthorizer::new();

        load_table(&authz, chain.resolved(None)).await.unwrap();

        assert_eq!(
            authz.tabular_checks(),
            vec![
                [
                    checks(&chain.view_key(0), &VIEW_ACTIONS, None),
                    checks(&chain.view_key(1), &VIEW_ACTIONS, None),
                ]
                .concat(),
                checks(&chain.target_key(), &TABLE_ACTIONS, None),
            ]
        );
    }

    /// A view as the target: a load reads its definition, so only whether the caller can see
    /// it is asked.
    #[tokio::test]
    async fn test_a_target_view_is_asked_only_whether_the_caller_can_see_it() {
        let chain = Chain::new(&[], ViewInfo::new_random(WarehouseId::new_random()));
        let authz = HidingAuthorizer::new();

        let (view, ()) =
            decide_load_chain::<ViewKind, _, ViewInfo>(&authz, &caller(), chain.resolved(None))
                .await
                .unwrap();

        assert_eq!(ViewOrTableInfo::from(view.tabular().clone()), chain.target);
        assert_eq!(
            authz.tabular_checks(),
            vec![checks(&chain.target_key(), &["GetMetadata"], None)]
        );
    }
}
