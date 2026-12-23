//! A load chain: what a load of a table, view or generic table passes through. That is the
//! views of its `referenced-by` list in chain order, then the target, each with its
//! namespace. A load without `referenced-by` has no views.

use std::collections::HashMap;

use itertools::Itertools as _;

use super::{
    ArcTagsOfRequestedObjects, AwaitingAuthorization, CurrentParents, DecisionScope, MissingObject,
    Resolved, load_warehouse, read_tags, refresh_parents_to_versions_of, tag_ancestors,
};
use crate::{
    CONFIG, WarehouseId,
    api::{RequestMetadata, iceberg::types::ReferencingView},
    server::tables::{effective_referenced_by, validate_referenced_by},
    service::{
        ArcResolvedWarehouse, CachePolicy, CatalogNamespaceOps, CatalogStore, CatalogTabularOps,
        GetTabularInfoError, NamespaceHierarchy, NamespaceId, NamespaceIdent, NamespaceWithParent,
        SecretStore, State, TableIdent, TabularId, TabularIdentBorrowed, TabularListFlags,
        TagTarget, TagsToRead, UnexpectedTabularInResponse, ViewInfo, ViewOrTableInfo,
        authz::Authorizer, events::context::EntityType,
    },
};

/// The load chain a request names: the target, and the views of its `referenced-by` list in
/// chain order. [`Self::new`] is the only way to build one, so every load treats the list the
/// same way.
#[derive(Debug, Clone)]
pub struct RequestedLoadChain<'a> {
    warehouse_id: WarehouseId,
    target: TabularIdentBorrowed<'a>,
    referencing_views: &'a [ReferencingView],
}

impl<'a> RequestedLoadChain<'a> {
    /// The load chain of a load of `target` in `warehouse_id`.
    ///
    /// `referenced_by` is validated first: its depth, the identifier of each entry, and that
    /// no entry names `target`. Without a trusted engine the list is dropped, because the
    /// security model of its views needs one. It is also dropped for a trusted engine that
    /// skips authorization, which enforces the security model of its views itself.
    ///
    /// # Errors
    /// A bad request if `referenced_by` is not valid.
    pub fn new(
        metadata: &RequestMetadata,
        warehouse_id: WarehouseId,
        target: TabularIdentBorrowed<'a>,
        referenced_by: Option<&'a [ReferencingView]>,
    ) -> crate::api::Result<Self> {
        validate_referenced_by(
            referenced_by,
            target.as_table_ident(),
            CONFIG.referenced_by.max_nesting_depth,
        )?;
        let referencing_views = if metadata.trusted_engine_skips_authorization() {
            &[]
        } else {
            effective_referenced_by(referenced_by, metadata.engines()).unwrap_or_default()
        };
        Ok(Self {
            warehouse_id,
            target,
            referencing_views,
        })
    }
}

/// The referencing views of a load in chain order, up to its first missing entry, and how
/// the chain ends, with the warehouse and the namespaces of the entries.
#[derive(Debug, Clone)]
pub struct LoadChain {
    warehouse: ArcResolvedWarehouse,
    /// The namespaces of the entries and their parents, keyed by id.
    namespaces: HashMap<NamespaceId, NamespaceWithParent>,
    views: Vec<(ViewInfo, NamespaceHierarchy)>,
    end: LoadChainEnd,
    /// The target as the request named it.
    requested_target: TableIdent,
    /// The tags the round read.
    tags: ArcTagsOfRequestedObjects,
}

/// How a load chain ends.
#[derive(Debug, Clone)]
pub(in crate::service) enum LoadChainEnd {
    /// The target, with its namespace. It has the kind it was looked up as.
    Target {
        target: ViewOrTableInfo,
        namespace: NamespaceHierarchy,
    },
    /// A referencing view is missing, or its namespace is. The chain ends before it.
    MissingView(MissingObject<TableIdent>),
    /// The target is missing, or its namespace is.
    MissingTarget(MissingObject<TableIdent>),
}

/// The parts of a [`LoadChain`]: the warehouse, the namespaces of the entries keyed by id,
/// the referencing views, how the chain ends and the target as the request named it.
pub(in crate::service) type LoadChainParts = (
    ArcResolvedWarehouse,
    HashMap<NamespaceId, NamespaceWithParent>,
    Vec<(ViewInfo, NamespaceHierarchy)>,
    LoadChainEnd,
    TableIdent,
    ArcTagsOfRequestedObjects,
);

impl LoadChain {
    /// A chain through `views` that ends in `end`, for the unit tests of the decision.
    #[cfg(test)]
    pub(in crate::service) fn new_for_tests(
        warehouse: ArcResolvedWarehouse,
        namespaces: HashMap<NamespaceId, NamespaceWithParent>,
        views: Vec<(ViewInfo, NamespaceHierarchy)>,
        end: LoadChainEnd,
        requested_target: TableIdent,
    ) -> Self {
        Self {
            warehouse,
            namespaces,
            views,
            end,
            requested_target,
            tags: ArcTagsOfRequestedObjects::default(),
        }
    }

    /// The objects whose tags its decisions need: the warehouse, every namespace it holds,
    /// each view and the target.
    fn tag_targets(&self) -> Vec<TagTarget> {
        let warehouse_id = self.warehouse.warehouse_id;
        let tabular = |tabular_id| TagTarget::Tabular {
            warehouse_id,
            tabular_id,
        };
        let namespaces = self
            .namespaces
            .keys()
            .map(|namespace_id| TagTarget::Namespace {
                warehouse_id,
                namespace_id: *namespace_id,
            });
        let views = self
            .views
            .iter()
            .map(|(view, _)| tabular(TabularId::View(view.tabular_id)));
        let target = match &self.end {
            LoadChainEnd::Target { target, .. } => Some(tabular(target.tabular_id())),
            LoadChainEnd::MissingView(_) | LoadChainEnd::MissingTarget(_) => None,
        };
        std::iter::once(TagTarget::Warehouse(warehouse_id))
            .chain(namespaces)
            .chain(views)
            .chain(target)
            .collect()
    }

    /// The tags its target's response needs with `target_tags`: those of the target, of what
    /// it inherits tags from and, for a table, of its columns.
    fn target_tag_reads(&self, target_tags: TargetTags) -> Vec<TagsToRead> {
        let (TargetTags::Read, LoadChainEnd::Target { target, namespace }) =
            (target_tags, &self.end)
        else {
            return Vec::new();
        };
        let warehouse_id = self.warehouse.warehouse_id;
        let tabular_id = target.tabular_id();
        let mut reads: Vec<TagsToRead> = tag_ancestors(namespace)
            .into_iter()
            .chain([TagTarget::Tabular {
                warehouse_id,
                tabular_id,
            }])
            .map(TagsToRead::Target)
            .collect();
        if matches!(tabular_id, TabularId::Table(_)) {
            reads.push(TagsToRead::AllColumnsOf {
                warehouse_id,
                tabular_id,
            });
        }
        reads
    }

    pub(in crate::service) fn into_parts(self) -> LoadChainParts {
        (
            self.warehouse,
            self.namespaces,
            self.views,
            self.end,
            self.requested_target,
            self.tags,
        )
    }

    /// The chain `requested` names, from what was loaded for it: the views up to the first
    /// entry that is missing, or whose namespace is missing or older than an entry in it
    /// needs.
    ///
    /// # Errors
    /// [`UnexpectedTabularInResponse`] if an entry before the target is not a view.
    fn from_loaded(
        requested: &RequestedLoadChain<'_>,
        parents: CurrentParents,
        tabulars: &HashMap<TableIdent, ViewOrTableInfo>,
    ) -> Result<Self, UnexpectedTabularInResponse> {
        let warehouse_id = parents.warehouse.warehouse_id;
        // An entry with its namespace, or the entry as missing, with its missing namespace.
        let entry = |ident: &TableIdent| {
            let missing = |parent| MissingObject::new(warehouse_id, ident.clone(), parent);
            let Some(info) = tabulars.get(ident) else {
                let namespace_loaded = parents.has_namespace_named(ident.namespace());
                return Err(missing(
                    (!namespace_loaded).then_some(EntityType::Namespace),
                ));
            };
            parents
                .hierarchy_of(info.namespace_id())
                .map(|namespace| (info.clone(), namespace))
                .ok_or_else(|| missing(Some(EntityType::Namespace)))
        };

        let mut views = Vec::with_capacity(requested.referencing_views.len());
        let mut end = None;
        for view in requested.referencing_views {
            let ident = view.as_ref();
            match entry(ident) {
                Ok((info, namespace)) => {
                    let info = info.into_view_info().ok_or_else(|| {
                        UnexpectedTabularInResponse::new()
                            .append_detail(format!("Load chain entry {ident} is not a view"))
                    })?;
                    views.push((info, namespace));
                }
                Err(missing) => {
                    end = Some(LoadChainEnd::MissingView(missing));
                    break;
                }
            }
        }
        let requested_target = requested.target.as_table_ident().clone();
        let end = end.unwrap_or_else(|| match entry(&requested_target) {
            Ok((target, namespace)) => LoadChainEnd::Target { target, namespace },
            Err(missing) => LoadChainEnd::MissingTarget(missing),
        });
        Ok(Self {
            warehouse: parents.warehouse,
            namespaces: parents.found.namespaces,
            views,
            end,
            requested_target,
            tags: ArcTagsOfRequestedObjects::default(),
        })
    }
}

impl DecisionScope for LoadChain {
    type Requested = TableIdent;
}

/// Whether a load reads the tags of its target, for what its response carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetTags {
    /// Read the target's own tags, those it inherits and a table's column tags: `loadTable`
    /// and `loadView`, whose labels they are.
    Read,
    /// Read none for the response: a load whose response carries no labels.
    Skip,
}

/// The load chain `chain` names: its referencing views in chain order, then the target. The
/// warehouse, the namespaces and the tabulars load at the same time, the warehouse with
/// `cache_policy`, the tabulars in one of the states of `flags`. With
/// [`TargetTags::Read`], the target's tags are read in the same statement as the tags of the
/// decision.
///
/// The chain ends at its first entry that is missing, or whose namespace is missing or still
/// older after a reload than an entry in it needs: one version counts for the whole
/// namespace, as in every batch.
///
/// # Errors
/// The store's error if it cannot read one of them, and an internal error if it returns an
/// entry before the target that is not a view.
pub async fn resolve_load_chain<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    cache_policy: CachePolicy,
    chain: &RequestedLoadChain<'_>,
    flags: TabularListFlags,
    target_tags: TargetTags,
) -> Resolved<LoadChain> {
    let warehouse_id = chain.warehouse_id;
    let target = chain.target.as_table_ident();
    let namespaces: Vec<&NamespaceIdent> = std::iter::once(target.namespace())
        .chain(
            chain
                .referencing_views
                .iter()
                .map(|view| view.as_ref().namespace()),
        )
        .unique()
        .collect();
    let tabulars: Vec<TabularIdentBorrowed<'_>> = std::iter::once(chain.target.clone())
        .chain(
            chain
                .referencing_views
                .iter()
                .map(|view| TabularIdentBorrowed::View(view.as_ref())),
        )
        .collect();
    let (warehouse, namespaces, tabulars) = tokio::join!(
        load_warehouse(state, cache_policy, warehouse_id),
        C::get_namespaces_by_ident(warehouse_id, &namespaces, state.catalog.clone()),
        C::get_tabular_infos_by_ident(warehouse_id, &tabulars, flags, state.catalog.clone()),
    );
    let missing_warehouse = || {
        AwaitingAuthorization::missing_parent(EntityType::Warehouse, warehouse_id, target.clone())
    };
    let Some(warehouse) = warehouse? else {
        return Ok(missing_warehouse());
    };
    let tabulars = tabulars?;
    let Some(parents) =
        refresh_parents_to_versions_of(state, warehouse, namespaces?, tabulars.values()).await?
    else {
        return Ok(missing_warehouse());
    };
    let chain =
        LoadChain::from_loaded(chain, parents, &tabulars).map_err(GetTabularInfoError::from)?;
    let response_reads = chain.target_tag_reads(target_tags);
    let tags = read_tags(state, None, chain.tag_targets(), response_reads).await?;
    Ok(LoadChain { tags, ..chain }.into())
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{HashMap, HashSet},
        sync::Arc,
    };

    use iceberg::NamespaceIdent;

    use super::*;
    use crate::{
        config::{MatchedEngines, TrinoEngineConfig, TrustedEngine},
        service::{FoundNamespaces, ResolvedWarehouse, TableInfo, UserId},
    };

    fn ident(namespace: &str, name: &str) -> TableIdent {
        TableIdent::new(NamespaceIdent::new(namespace.to_string()), name.to_string())
    }

    fn trusted_caller() -> RequestMetadata {
        let mut metadata = RequestMetadata::test_user(UserId::new_unchecked("test", "caller"));
        metadata.set_engines(MatchedEngines::single(TrustedEngine::Trino(
            TrinoEngineConfig {
                owner_property: "trino.owner".to_string(),
                identities: HashMap::new(),
                skip_authorization: false,
            },
        )));
        metadata
    }

    #[test]
    fn test_referenced_by_is_validated_and_kept_only_with_a_trusted_engine() {
        let warehouse_id = WarehouseId::new_random();
        let target = ident("ns", "t");
        let views = [ReferencingView::new(ident("ns", "v"))];
        let untrusted = RequestMetadata::test_user(UserId::new_unchecked("test", "caller"));
        let trusted = trusted_caller();
        let skipping_authorization = RequestMetadata::test_trusted_engine(
            UserId::new_unchecked("test", "caller"),
            crate::api::endpoints::CatalogV1Endpoint::LoadTable.into(),
            TrustedEngine::Trino(TrinoEngineConfig {
                owner_property: "trino.owner".to_string(),
                identities: HashMap::new(),
                skip_authorization: true,
            }),
        );

        // (case, metadata, the views the chain keeps)
        let cases: [(&str, &RequestMetadata, &[ReferencingView]); 3] = [
            ("no trusted engine", &untrusted, &[]),
            ("a trusted engine", &trusted, &views),
            (
                "a trusted engine that skips authorization",
                &skipping_authorization,
                &[],
            ),
        ];
        for (case, metadata, expected) in cases {
            let chain = RequestedLoadChain::new(
                metadata,
                warehouse_id,
                TabularIdentBorrowed::Table(&target),
                Some(&views),
            )
            .unwrap();
            assert_eq!(chain.referencing_views, expected, "case: {case}");
        }

        let naming_the_target = [ReferencingView::new(target.clone())];
        for metadata in [&untrusted, &trusted] {
            let error = RequestedLoadChain::new(
                metadata,
                warehouse_id,
                TabularIdentBorrowed::Table(&target),
                Some(&naming_the_target),
            )
            .unwrap_err();
            assert_eq!(
                (error.error.code, error.error.r#type.as_str()),
                (400, "ReferencedByContainsTarget")
            );
        }
    }

    /// Loaded objects: a namespace, the views `v1` and `v2`, and the table `t`, the target of
    /// the chain.
    struct Loaded {
        warehouse_id: WarehouseId,
        namespace: NamespaceWithParent,
        tabulars: HashMap<TableIdent, ViewOrTableInfo>,
    }

    impl Loaded {
        /// The tabulars are in the loaded namespace, or in `tabulars_in` if given.
        fn new(tabulars_in: Option<NamespaceId>) -> Self {
            let warehouse_id = WarehouseId::new_random();
            let namespace =
                NamespaceHierarchy::new_with_id(warehouse_id, NamespaceId::new_random()).namespace;
            let namespace_id = tabulars_in.unwrap_or(namespace.namespace_id());
            let mut loaded = Self {
                warehouse_id,
                namespace,
                tabulars: HashMap::new(),
            };
            for name in ["v1", "v2"] {
                let mut view = ViewInfo::new_random(warehouse_id);
                view.requested_ident = loaded.ident(name);
                view.namespace_id = namespace_id;
                loaded.add(view);
            }
            let mut table = TableInfo::new_random(warehouse_id);
            table.requested_ident = loaded.ident("t");
            table.namespace_id = namespace_id;
            loaded.add(table);
            loaded
        }

        /// `name` in the loaded namespace.
        fn ident(&self, name: &str) -> TableIdent {
            TableIdent::new(
                self.namespace.requested_namespace_ident().clone(),
                name.to_string(),
            )
        }

        fn add(&mut self, info: impl Into<ViewOrTableInfo>) {
            let info = info.into();
            self.tabulars
                .insert(info.requested_tabular_ident().clone(), info);
        }

        /// What [`LoadChain::from_loaded`] makes of the chain to `t` through `views`.
        /// `outdated` marks the namespace as still older than its tabulars need.
        fn chain(
            &self,
            views: &[TableIdent],
            outdated: bool,
        ) -> Result<LoadChain, UnexpectedTabularInResponse> {
            let views: Vec<ReferencingView> =
                views.iter().cloned().map(ReferencingView::new).collect();
            let target = self.ident("t");
            let metadata = trusted_caller();
            let requested = RequestedLoadChain::new(
                &metadata,
                self.warehouse_id,
                TabularIdentBorrowed::Table(&target),
                Some(&views),
            )
            .unwrap();
            let namespace_id = self.namespace.namespace_id();
            let name = self.namespace.requested_namespace_ident().clone();
            let parents = CurrentParents {
                warehouse: Arc::new(ResolvedWarehouse::new_with_id(self.warehouse_id)),
                found: FoundNamespaces {
                    namespaces: HashMap::from([(namespace_id, self.namespace.clone())]),
                    ids: HashMap::from([(name, namespace_id)]),
                },
                outdated: if outdated {
                    HashSet::from([namespace_id])
                } else {
                    HashSet::new()
                },
            };
            LoadChain::from_loaded(&requested, parents, &self.tabulars)
        }
    }

    /// The names of the chain's views, and how it ends: the name of the target, or of the
    /// missing entry with its missing parent.
    fn summary(chain: &LoadChain) -> (Vec<String>, &'static str, String, Option<EntityType>) {
        let views = chain
            .views
            .iter()
            .map(|(view, _)| view.requested_ident.name().to_string())
            .collect();
        let (end, name, missing_parent) = match &chain.end {
            LoadChainEnd::Target { target, .. } => {
                ("target", target.requested_tabular_ident(), None)
            }
            LoadChainEnd::MissingView(missing) => (
                "missing view",
                &missing.clone().into_requested(),
                missing.missing_parent(),
            ),
            LoadChainEnd::MissingTarget(missing) => (
                "missing target",
                &missing.clone().into_requested(),
                missing.missing_parent(),
            ),
        };
        (views, end, name.name().to_string(), missing_parent)
    }

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn test_the_chain_ends_at_its_first_missing_entry() {
        let loaded = Loaded::new(None);
        let elsewhere = TableIdent::new(NamespaceIdent::new("missing_ns".to_string()), "v".into());

        let cases = [
            (
                vec![loaded.ident("v1"), loaded.ident("v2")],
                (names(&["v1", "v2"]), "target", "t", None),
            ),
            (
                vec![loaded.ident("v1"), loaded.ident("gone"), elsewhere.clone()],
                (names(&["v1"]), "missing view", "gone", None),
            ),
            (
                vec![elsewhere.clone(), loaded.ident("gone")],
                (names(&[]), "missing view", "v", Some(EntityType::Namespace)),
            ),
        ];
        for (views, (expected_views, end, name, missing_parent)) in cases {
            assert_eq!(
                summary(&loaded.chain(&views, false).unwrap()),
                (expected_views, end, name.to_string(), missing_parent),
                "{views:?}"
            );
        }
    }

    #[test]
    fn test_a_missing_target_ends_the_chain_after_its_views() {
        let mut loaded = Loaded::new(None);
        loaded.tabulars.remove(&loaded.ident("t"));

        let chain = loaded.chain(&[loaded.ident("v1")], false).unwrap();

        assert_eq!(
            summary(&chain),
            (names(&["v1"]), "missing target", "t".to_string(), None)
        );
    }

    /// An entry whose namespace was not loaded, or is still older than an entry in it needs,
    /// counts as missing below its namespace.
    #[test]
    fn test_an_entry_whose_namespace_was_not_loaded_or_is_outdated_is_missing() {
        let loaded = Loaded::new(None);
        let not_loaded = Loaded::new(Some(NamespaceId::new_random()));

        for (case, loaded, outdated) in [
            ("not loaded", &not_loaded, false),
            ("outdated", &loaded, true),
        ] {
            assert_eq!(
                summary(&loaded.chain(&[loaded.ident("v1")], outdated).unwrap()),
                (
                    names(&[]),
                    "missing view",
                    "v1".to_string(),
                    Some(EntityType::Namespace)
                ),
                "{case}"
            );
            assert_eq!(
                summary(&loaded.chain(&[], outdated).unwrap()),
                (
                    names(&[]),
                    "missing target",
                    "t".to_string(),
                    Some(EntityType::Namespace)
                ),
                "{case}"
            );
        }
    }

    #[test]
    fn test_an_entry_before_the_target_that_is_not_a_view_is_an_internal_error() {
        let mut loaded = Loaded::new(None);
        let mut table = TableInfo::new_random(loaded.warehouse_id);
        table.requested_ident = loaded.ident("v1");
        table.namespace_id = loaded.namespace.namespace_id();
        loaded.add(table);

        let error = loaded.chain(&[loaded.ident("v1")], false).unwrap_err();

        assert_eq!(
            error.stack,
            vec![format!(
                "Load chain entry {} is not a view",
                loaded.ident("v1")
            )]
        );
    }
}
