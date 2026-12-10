//! Mapping from Lakekeeper's authorizer-agnostic actions to this model's relations.
//!
//! One naming bridge is worth knowing up front: what the neutral API calls a
//! **grant** this model has always called an **assignment**. They are the same
//! concept — an edge saying a principal holds a permission on a resource — so
//! `Catalog*Action::ReadGrants` and `API*Action::ReadAssignments` both map to
//! `can_read_assignments`, and no new relation is needed for the grants API.

use lakekeeper::{
    api::management::v1::check::{RoleAssignee, UserOrRole},
    service::{
        authn::UserId,
        authz::{
            CatalogConnectionAction, CatalogGenericTableAction, CatalogNamespaceAction,
            CatalogProjectAction, CatalogRoleAction, CatalogServerAction, CatalogTableAction,
            CatalogTagAction, CatalogViewAction, CatalogWarehouseAction, ConnectionAction,
            GenericTableAction, NamespaceAction, ProjectAction, ReadsGrants, RoleAction,
            ServerAction, TableAction, TagAction, ViewAction, WarehouseAction,
        },
    },
};
use serde::{Deserialize, Serialize};
use strum::{IntoEnumIterator, IntoStaticStr};
use strum_macros::{EnumIter, EnumString};

use crate::{
    FgaType, ParseOpenFgaEntityError,
    entities::{OpenFgaEntity, ParseOpenFgaEntity},
};

pub(super) trait Assignment: Sized {
    type Relation: ReducedRelation + GrantableRelation + RevocableRelation + IntoEnumIterator;
    fn try_from_user(
        user: &str,
        relation: &Self::Relation,
    ) -> Result<Self, ParseOpenFgaEntityError>;

    fn openfga_user(&self) -> String;

    fn relation(&self) -> Self::Relation;
}

pub(super) trait OpenFgaRelation:
    std::fmt::Display + Eq + PartialEq + Clone + Sized + Copy + std::hash::Hash
{
}

/// Trait for a subset of relations (i.e. actions)
/// that can be converted to the corresponding full type
pub(super) trait ReducedRelation: Clone + Sized + Eq + PartialEq {
    type OpenFgaRelation: OpenFgaRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation;
}

pub(super) trait GrantableRelation: ReducedRelation {
    fn grant_relation(&self) -> Self::OpenFgaRelation;
}

/// Taking a privilege back, as opposed to handing it out: delegation is gated by
/// `pass_grants`, administration by `manage_grants`. Only the privileges `pass_grants`
/// can delegate differ between the two directions; every other relation answers both
/// alike.
pub(super) trait RevocableRelation: GrantableRelation {
    fn revoke_relation(&self) -> Self::OpenFgaRelation;
}

impl ParseOpenFgaEntity for UserOrRole {
    fn try_from_openfga_id(r#type: FgaType, id: &str) -> Result<Self, ParseOpenFgaEntityError> {
        match r#type {
            FgaType::User => Ok(UserOrRole::User(UserId::try_from_openfga_id(r#type, id)?)),
            FgaType::Role => Ok(UserOrRole::Role(RoleAssignee::try_from_openfga_id(
                r#type, id,
            )?)),
            _ => Err(ParseOpenFgaEntityError::UnexpectedEntity {
                r#type: vec![FgaType::User, FgaType::Role],
                value: id.to_string(),
                reason: format!("Expected user or role type, but got {type}"),
            }),
        }
    }
}

impl OpenFgaEntity for UserOrRole {
    fn to_openfga(&self) -> String {
        match self {
            UserOrRole::User(user) => user.to_openfga(),
            UserOrRole::Role(role) => role.to_openfga(),
        }
    }

    fn openfga_type(&self) -> FgaType {
        match self {
            UserOrRole::User(_) => FgaType::User,
            UserOrRole::Role(_) => FgaType::Role,
        }
    }
}

/// Role Relations in the `OpenFGA` schema
#[derive(
    Debug,
    Copy,
    Clone,
    strum_macros::Display,
    Hash,
    Eq,
    PartialEq,
    EnumIter,
    strum_macros::VariantNames,
    strum_macros::EnumCount,
)]
#[strum(serialize_all = "snake_case")]
pub enum RoleRelation {
    // -- Hierarchical relations --
    Project,
    // -- Direct relations --
    Assignee,
    Ownership,
    // -- Actions --
    CanAssume,
    CanGrantAssignee,
    CanChangeOwnership,
    CanDelete,
    CanUpdate,
    CanUpdateSourceSystem,
    CanRead,
    CanReadMetadata,
    CanReadAssignments,
}
impl RoleAction for RoleRelation {}

impl From<CatalogRoleAction> for RoleRelation {
    fn from(action: CatalogRoleAction) -> Self {
        action.to_openfga()
    }
}

impl OpenFgaRelation for RoleRelation {}

impl RoleRelation {
    /// Lakekeeper answers this relation itself and never asks `OpenFGA` for it.
    pub(super) fn is_answered_without_openfga(self) -> bool {
        matches!(self, Self::CanReadMetadata)
    }
}

/// Relations of `fga_type` that the server checks or writes in `OpenFGA`.
/// `None` for the types that record applied model versions: `openfga-client`
/// reads and writes them, not this server.
pub(super) fn relations_in_use(fga_type: &FgaType) -> Option<Vec<String>> {
    fn all<R: IntoEnumIterator + std::fmt::Display>() -> Vec<String> {
        R::iter().map(|relation| relation.to_string()).collect()
    }
    match fga_type {
        FgaType::User => Some(Vec::new()),
        FgaType::Role => Some(
            RoleRelation::iter()
                .filter(|relation| !relation.is_answered_without_openfga())
                .map(|relation| relation.to_string())
                .collect(),
        ),
        FgaType::Server => Some(all::<ServerRelation>()),
        FgaType::Project => Some(all::<ProjectRelation>()),
        FgaType::Warehouse => Some(all::<WarehouseRelation>()),
        FgaType::Namespace => Some(all::<NamespaceRelation>()),
        FgaType::Table => Some(all::<TableRelation>()),
        FgaType::View => Some(all::<ViewRelation>()),
        FgaType::GenericTable => Some(all::<GenericTableRelation>()),
        FgaType::Tag => Some(all::<TagRelation>()),
        FgaType::Connection => Some(all::<ConnectionRelation>()),
        FgaType::ModelVersion | FgaType::AuthModelId => None,
    }
}

#[derive(Debug, Clone, Deserialize, Copy, Eq, PartialEq, EnumIter, EnumString, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "open-api", schema(as=RoleRelation))]
pub(super) enum APIRoleRelation {
    Assignee,
    Ownership,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum RoleAssignment {
    #[cfg_attr(feature = "open-api", schema(title = "RoleAssignmentAssignee"))]
    Assignee(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "RoleAssignmentOwnership"))]
    Ownership(UserOrRole),
}

impl GrantableRelation for APIRoleRelation {
    fn grant_relation(&self) -> Self::OpenFgaRelation {
        match self {
            APIRoleRelation::Assignee => RoleRelation::CanGrantAssignee,
            APIRoleRelation::Ownership => RoleRelation::CanChangeOwnership,
        }
    }
}

impl Assignment for RoleAssignment {
    type Relation = APIRoleRelation;

    fn try_from_user(
        user: &str,
        relation: &Self::Relation,
    ) -> Result<Self, ParseOpenFgaEntityError> {
        match relation {
            APIRoleRelation::Assignee => {
                UserOrRole::parse_from_openfga(user).map(RoleAssignment::Assignee)
            }
            APIRoleRelation::Ownership => {
                UserOrRole::parse_from_openfga(user).map(RoleAssignment::Ownership)
            }
        }
    }

    fn openfga_user(&self) -> String {
        match self {
            RoleAssignment::Ownership(user) | RoleAssignment::Assignee(user) => user.to_openfga(),
        }
    }

    fn relation(&self) -> Self::Relation {
        match self {
            RoleAssignment::Ownership(_) => APIRoleRelation::Ownership,
            RoleAssignment::Assignee(_) => APIRoleRelation::Assignee,
        }
    }
}

#[derive(Copy, Debug, Clone, Eq, PartialEq, Serialize, Deserialize, EnumIter)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=RoleAction))]
#[serde(rename_all = "snake_case")]
pub(super) enum APIRoleAction {
    Assume,
    CanGrantAssignee,
    CanChangeOwnership,
    Delete,
    Update,
    Read,
    ReadAssignments,
}

#[derive(Copy, Debug, Clone, Eq, PartialEq, Serialize, Deserialize, EnumIter)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub(super) enum OpenFGARoleAction {
    Assume,
    CanGrantAssignee,
    CanChangeOwnership,
    ReadAssignments,
}

impl ReducedRelation for APIRoleRelation {
    type OpenFgaRelation = RoleRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APIRoleRelation::Assignee => RoleRelation::Assignee,
            APIRoleRelation::Ownership => RoleRelation::Ownership,
        }
    }
}

impl ReducedRelation for APIRoleAction {
    type OpenFgaRelation = RoleRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APIRoleAction::Assume => RoleRelation::CanAssume,
            APIRoleAction::CanGrantAssignee => RoleRelation::CanGrantAssignee,
            APIRoleAction::CanChangeOwnership => RoleRelation::CanChangeOwnership,
            APIRoleAction::Delete => RoleRelation::CanDelete,
            APIRoleAction::Update => RoleRelation::CanUpdate,
            APIRoleAction::Read => RoleRelation::CanRead,
            APIRoleAction::ReadAssignments => RoleRelation::CanReadAssignments,
        }
    }
}

impl ReducedRelation for OpenFGARoleAction {
    type OpenFgaRelation = RoleRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            OpenFGARoleAction::Assume => RoleRelation::CanAssume,
            OpenFGARoleAction::CanGrantAssignee => RoleRelation::CanGrantAssignee,
            OpenFGARoleAction::CanChangeOwnership => RoleRelation::CanChangeOwnership,
            OpenFGARoleAction::ReadAssignments => RoleRelation::CanReadAssignments,
        }
    }
}

impl ReducedRelation for CatalogRoleAction {
    type OpenFgaRelation = RoleRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            CatalogRoleAction::Delete { .. } => RoleRelation::CanDelete,
            CatalogRoleAction::Update => RoleRelation::CanUpdate,
            CatalogRoleAction::Read => RoleRelation::CanRead,
            CatalogRoleAction::ReadMetadata => RoleRelation::CanReadMetadata,
            CatalogRoleAction::ManageRoleAssignments => RoleRelation::CanGrantAssignee,
            CatalogRoleAction::ReadRoleAssignments => RoleRelation::CanReadAssignments,
            CatalogRoleAction::UpdateSourceSystem { .. } => RoleRelation::CanUpdateSourceSystem,
        }
    }
}

/// Tag (governance tag definition) Relations in the `OpenFGA` schema
#[derive(
    Debug,
    Copy,
    Clone,
    strum_macros::Display,
    Hash,
    Eq,
    PartialEq,
    EnumIter,
    strum_macros::VariantNames,
    strum_macros::EnumCount,
)]
#[strum(serialize_all = "snake_case")]
pub enum TagRelation {
    // -- Hierarchical relations --
    Project,
    // -- Direct relations --
    Ownership,
    Apply,
    // -- Actions --
    CanRead,
    CanUpdate,
    CanDelete,
    CanApply,
    CanGrantApply,
    CanChangeOwnership,
    CanReadAssignments,
    CanReadAttachments,
}
impl TagAction for TagRelation {}

impl From<CatalogTagAction> for TagRelation {
    fn from(action: CatalogTagAction) -> Self {
        action.to_openfga()
    }
}

impl OpenFgaRelation for TagRelation {}

impl ReducedRelation for CatalogTagAction {
    type OpenFgaRelation = TagRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            CatalogTagAction::Read => TagRelation::CanRead,
            CatalogTagAction::Update => TagRelation::CanUpdate,
            CatalogTagAction::Delete => TagRelation::CanDelete,
            // Attach and detach carry the same tag-side gate: stripping a governance
            // tag must not be possible with target rights alone.
            CatalogTagAction::Apply | CatalogTagAction::Remove => TagRelation::CanApply,
            CatalogTagAction::ReadAttachments => TagRelation::CanReadAttachments,
            // Same permission as `APITagAction::ReadAssignments`; see the
            // grant/assignment naming note at the top of this file.
            CatalogTagAction::ReadGrants => TagRelation::CanReadAssignments,
        }
    }
}

/// Connection relations in the `OpenFGA` schema
#[derive(
    Debug,
    Copy,
    Clone,
    strum_macros::Display,
    Hash,
    Eq,
    PartialEq,
    EnumIter,
    strum_macros::VariantNames,
    strum_macros::EnumCount,
)]
#[strum(serialize_all = "snake_case")]
pub enum ConnectionRelation {
    // -- Hierarchical relations --
    Project,
    // -- Direct relations --
    Ownership,
    // -- Actions --
    CanGetMetadata,
    CanIncludeInList,
    CanRename,
    CanUpdateSettings,
    CanUpdateConnectionLogin,
    CanUpdateEndpoint,
}
impl ConnectionAction for ConnectionRelation {}

impl ReadsGrants for ConnectionRelation {
    // A connection has no grants to read.
    fn reads_grants(&self) -> bool {
        false
    }
}

impl From<CatalogConnectionAction> for ConnectionRelation {
    fn from(action: CatalogConnectionAction) -> Self {
        action.to_openfga()
    }
}

impl OpenFgaRelation for ConnectionRelation {}

impl ReducedRelation for CatalogConnectionAction {
    type OpenFgaRelation = ConnectionRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            CatalogConnectionAction::GetMetadata => ConnectionRelation::CanGetMetadata,
            CatalogConnectionAction::IncludeInList => ConnectionRelation::CanIncludeInList,
            CatalogConnectionAction::Rename => ConnectionRelation::CanRename,
            CatalogConnectionAction::UpdateSettings => ConnectionRelation::CanUpdateSettings,
            CatalogConnectionAction::UpdateConnectionLogin => {
                ConnectionRelation::CanUpdateConnectionLogin
            }
            CatalogConnectionAction::UpdateEndpoint { .. } => ConnectionRelation::CanUpdateEndpoint,
        }
    }
}

/// The directly-assignable relations of a tag definition: the per-tag delegation
/// points a grantor can hand out or revoke.
#[derive(Debug, Clone, Deserialize, Copy, Eq, PartialEq, EnumIter, EnumString, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "open-api", schema(as=TagRelation))]
pub(super) enum APITagRelation {
    Ownership,
    Apply,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum TagAssignment {
    #[cfg_attr(feature = "open-api", schema(title = "TagAssignmentOwnership"))]
    Ownership(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "TagAssignmentApply"))]
    Apply(UserOrRole),
}

impl GrantableRelation for APITagRelation {
    fn grant_relation(&self) -> Self::OpenFgaRelation {
        match self {
            APITagRelation::Ownership => TagRelation::CanChangeOwnership,
            APITagRelation::Apply => TagRelation::CanGrantApply,
        }
    }
}

impl Assignment for TagAssignment {
    type Relation = APITagRelation;

    fn try_from_user(
        user: &str,
        relation: &Self::Relation,
    ) -> Result<Self, ParseOpenFgaEntityError> {
        match relation {
            APITagRelation::Ownership => {
                UserOrRole::parse_from_openfga(user).map(TagAssignment::Ownership)
            }
            APITagRelation::Apply => UserOrRole::parse_from_openfga(user).map(TagAssignment::Apply),
        }
    }

    fn openfga_user(&self) -> String {
        match self {
            TagAssignment::Ownership(user) | TagAssignment::Apply(user) => user.to_openfga(),
        }
    }

    fn relation(&self) -> Self::Relation {
        match self {
            TagAssignment::Ownership(_) => APITagRelation::Ownership,
            TagAssignment::Apply(_) => APITagRelation::Apply,
        }
    }
}

impl ReducedRelation for APITagRelation {
    type OpenFgaRelation = TagRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APITagRelation::Ownership => TagRelation::Ownership,
            APITagRelation::Apply => TagRelation::Apply,
        }
    }
}

/// Server Relations in the `OpenFGA` schema
#[derive(
    Copy,
    Debug,
    Clone,
    strum_macros::Display,
    Hash,
    Eq,
    PartialEq,
    EnumIter,
    strum_macros::VariantNames,
    strum_macros::EnumCount,
)]
#[strum(serialize_all = "snake_case")]
pub enum ServerRelation {
    // -- Hierarchical relations --
    Project,
    // -- Direct relations --
    Admin,
    Operator,
    // -- Actions --
    CanCreateProject,
    CanListAllProjects,
    CanListUsers,
    CanProvisionUsers,
    CanUpdateUsers,
    CanDeleteUsers,
    CanReadAssignments,
    CanGrantAdmin,
    CanGrantOperator,
}
impl ServerAction for ServerRelation {}
impl OpenFgaRelation for ServerRelation {}

impl From<CatalogServerAction> for ServerRelation {
    fn from(action: CatalogServerAction) -> Self {
        action.to_openfga()
    }
}

#[derive(
    Debug, Clone, Deserialize, Copy, Hash, Eq, PartialEq, EnumIter, EnumString, IntoStaticStr,
)]
#[strum(serialize_all = "snake_case")]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "open-api", schema(as=ServerRelation))]
pub(super) enum APIServerRelation {
    Admin,
    Operator,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum ServerAssignment {
    #[cfg_attr(feature = "open-api", schema(title = "ServerAssignmentAdmin"))]
    Admin(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ServerAssignmentOperator"))]
    Operator(UserOrRole),
}

impl GrantableRelation for APIServerRelation {
    fn grant_relation(&self) -> ServerRelation {
        match self {
            APIServerRelation::Admin => ServerRelation::CanGrantAdmin,
            APIServerRelation::Operator => ServerRelation::CanGrantOperator,
        }
    }
}

impl Assignment for ServerAssignment {
    type Relation = APIServerRelation;

    fn try_from_user(
        user: &str,
        relation: &Self::Relation,
    ) -> Result<Self, ParseOpenFgaEntityError> {
        match relation {
            APIServerRelation::Admin => {
                UserOrRole::parse_from_openfga(user).map(ServerAssignment::Admin)
            }
            APIServerRelation::Operator => {
                UserOrRole::parse_from_openfga(user).map(ServerAssignment::Operator)
            }
        }
    }

    fn openfga_user(&self) -> String {
        match self {
            ServerAssignment::Admin(user) | ServerAssignment::Operator(user) => user.to_openfga(),
        }
    }

    fn relation(&self) -> Self::Relation {
        match self {
            ServerAssignment::Admin(_) => APIServerRelation::Admin,
            ServerAssignment::Operator(_) => APIServerRelation::Operator,
        }
    }
}

#[derive(Copy, Debug, Clone, Hash, Eq, PartialEq, Serialize, Deserialize, EnumIter)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=ServerAction))]
#[serde(rename_all = "snake_case")]
pub(super) enum APIServerAction {
    /// Can create items inside the server (can create Warehouses).
    CreateProject,
    /// Can update all users on this server.
    UpdateUsers,
    /// Can delete users on this server apart from myself.
    DeleteUsers,
    /// Can List all users on this server.
    ListUsers,
    /// Can grant global Admin
    GrantAdmin,
    /// Can provision user
    ProvisionUsers,
    /// Can read assignments
    ReadAssignments,
}

#[derive(Copy, Debug, Clone, Eq, PartialEq, Serialize, Deserialize, EnumIter)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub(super) enum OpenFGAServerAction {
    ReadAssignments,
    GrantAdmin,
}

impl ReducedRelation for APIServerRelation {
    type OpenFgaRelation = ServerRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APIServerRelation::Admin => ServerRelation::Admin,
            APIServerRelation::Operator => ServerRelation::Operator,
        }
    }
}

impl ReducedRelation for CatalogServerAction {
    type OpenFgaRelation = ServerRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            CatalogServerAction::CreateProject { .. } => ServerRelation::CanCreateProject,
            CatalogServerAction::UpdateUsers => ServerRelation::CanUpdateUsers,
            CatalogServerAction::DeleteUsers => ServerRelation::CanDeleteUsers,
            CatalogServerAction::ListUsers => ServerRelation::CanListUsers,
            CatalogServerAction::ProvisionUsers => ServerRelation::CanProvisionUsers,
            // Same permission as `APIServerAction::ReadAssignments`; see the
            // grant/assignment naming note at the top of this file.
            CatalogServerAction::ReadGrants => ServerRelation::CanReadAssignments,
        }
    }
}

impl ReducedRelation for APIServerAction {
    type OpenFgaRelation = ServerRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APIServerAction::CreateProject => ServerRelation::CanCreateProject,
            APIServerAction::UpdateUsers => ServerRelation::CanUpdateUsers,
            APIServerAction::DeleteUsers => ServerRelation::CanDeleteUsers,
            APIServerAction::ListUsers => ServerRelation::CanListUsers,
            APIServerAction::ProvisionUsers => ServerRelation::CanProvisionUsers,
            APIServerAction::ReadAssignments => ServerRelation::CanReadAssignments,
            APIServerAction::GrantAdmin => ServerRelation::CanGrantAdmin,
        }
    }
}

impl ReducedRelation for OpenFGAServerAction {
    type OpenFgaRelation = ServerRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            OpenFGAServerAction::ReadAssignments => ServerRelation::CanReadAssignments,
            OpenFGAServerAction::GrantAdmin => ServerRelation::CanGrantAdmin,
        }
    }
}

#[derive(
    Copy,
    Debug,
    Clone,
    strum_macros::Display,
    Hash,
    Eq,
    PartialEq,
    EnumIter,
    strum_macros::VariantNames,
    strum_macros::EnumCount,
)]
#[strum(serialize_all = "snake_case")]
pub enum ProjectRelation {
    // -- Hierarchical relations --
    Warehouse,
    Server,
    // -- Direct relations --
    ProjectAdmin,
    SecurityAdmin,
    DataAdmin,
    RoleCreator,
    TagCreator,
    Describe,
    Select,
    Create,
    /// The write tier.
    Write,
    Modify,
    // -- Actions --
    CanCreateWarehouse,
    CanDelete,
    CanRename,
    CanGetMetadata,
    CanListWarehouses,
    CanIncludeInList,
    CanCreateRole,
    CanListRoles,
    CanSearchRoles,
    CanCreateTag,
    CanListTags,
    CanCreateConnection,
    CanListConnections,
    CanReadAssignments,
    CanGrantRoleCreator,
    CanGrantTagCreator,
    CanGrantCreate,
    CanGrantDescribe,
    CanGrantWrite,
    CanGrantModify,
    CanGrantSelect,
    CanGrantProjectAdmin,
    CanGrantSecurityAdmin,
    CanGrantDataAdmin,
    CanGetEndpointStatistics,
    CanModifyTaskQueueConfig,
    CanGetTaskQueueConfig,
    CanGetProjectTasks,
    CanControlProjectTasks,
}
impl ProjectAction for ProjectRelation {}
impl OpenFgaRelation for ProjectRelation {}

impl From<CatalogProjectAction> for ProjectRelation {
    fn from(action: CatalogProjectAction) -> Self {
        action.to_openfga()
    }
}

#[derive(Debug, Clone, Deserialize, Copy, Eq, PartialEq, EnumIter, EnumString, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "open-api", schema(as=ProjectRelation))]
pub(super) enum APIProjectRelation {
    ProjectAdmin,
    SecurityAdmin,
    DataAdmin,
    RoleCreator,
    TagCreator,
    Describe,
    Select,
    Create,
    Write,
    Modify,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum ProjectAssignment {
    #[cfg_attr(feature = "open-api", schema(title = "ProjectAssignmentProjectAdmin"))]
    ProjectAdmin(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ProjectAssignmentSecurityAdmin"))]
    SecurityAdmin(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ProjectAssignmentDataAdmin"))]
    DataAdmin(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ProjectAssignmentRoleCreator"))]
    RoleCreator(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ProjectAssignmentTagCreator"))]
    TagCreator(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ProjectAssignmentDescribe"))]
    Describe(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ProjectAssignmentSelect"))]
    Select(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ProjectAssignmentCreate"))]
    Create(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ProjectAssignmentWrite"))]
    Write(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ProjectAssignmentModify"))]
    Modify(UserOrRole),
}

impl GrantableRelation for APIProjectRelation {
    fn grant_relation(&self) -> ProjectRelation {
        match self {
            APIProjectRelation::ProjectAdmin => ProjectRelation::CanGrantProjectAdmin,
            APIProjectRelation::SecurityAdmin => ProjectRelation::CanGrantSecurityAdmin,
            APIProjectRelation::DataAdmin => ProjectRelation::CanGrantDataAdmin,
            APIProjectRelation::RoleCreator => ProjectRelation::CanGrantRoleCreator,
            APIProjectRelation::TagCreator => ProjectRelation::CanGrantTagCreator,
            APIProjectRelation::Describe => ProjectRelation::CanGrantDescribe,
            APIProjectRelation::Select => ProjectRelation::CanGrantSelect,
            APIProjectRelation::Create => ProjectRelation::CanGrantCreate,
            APIProjectRelation::Write => ProjectRelation::CanGrantWrite,
            APIProjectRelation::Modify => ProjectRelation::CanGrantModify,
        }
    }
}

impl Assignment for ProjectAssignment {
    type Relation = APIProjectRelation;

    fn try_from_user(
        user: &str,
        relation: &Self::Relation,
    ) -> Result<Self, ParseOpenFgaEntityError> {
        match relation {
            APIProjectRelation::ProjectAdmin => {
                UserOrRole::parse_from_openfga(user).map(ProjectAssignment::ProjectAdmin)
            }
            APIProjectRelation::SecurityAdmin => {
                UserOrRole::parse_from_openfga(user).map(ProjectAssignment::SecurityAdmin)
            }
            APIProjectRelation::DataAdmin => {
                UserOrRole::parse_from_openfga(user).map(ProjectAssignment::DataAdmin)
            }
            APIProjectRelation::RoleCreator => {
                UserOrRole::parse_from_openfga(user).map(ProjectAssignment::RoleCreator)
            }
            APIProjectRelation::TagCreator => {
                UserOrRole::parse_from_openfga(user).map(ProjectAssignment::TagCreator)
            }
            APIProjectRelation::Describe => {
                UserOrRole::parse_from_openfga(user).map(ProjectAssignment::Describe)
            }
            APIProjectRelation::Select => {
                UserOrRole::parse_from_openfga(user).map(ProjectAssignment::Select)
            }
            APIProjectRelation::Create => {
                UserOrRole::parse_from_openfga(user).map(ProjectAssignment::Create)
            }
            APIProjectRelation::Write => {
                UserOrRole::parse_from_openfga(user).map(ProjectAssignment::Write)
            }
            APIProjectRelation::Modify => {
                UserOrRole::parse_from_openfga(user).map(ProjectAssignment::Modify)
            }
        }
    }

    fn openfga_user(&self) -> String {
        match self {
            ProjectAssignment::ProjectAdmin(user)
            | ProjectAssignment::SecurityAdmin(user)
            | ProjectAssignment::DataAdmin(user)
            | ProjectAssignment::RoleCreator(user)
            | ProjectAssignment::TagCreator(user)
            | ProjectAssignment::Describe(user)
            | ProjectAssignment::Select(user)
            | ProjectAssignment::Create(user)
            | ProjectAssignment::Write(user)
            | ProjectAssignment::Modify(user) => user.to_openfga(),
        }
    }

    fn relation(&self) -> Self::Relation {
        match self {
            ProjectAssignment::ProjectAdmin(_) => APIProjectRelation::ProjectAdmin,
            ProjectAssignment::SecurityAdmin(_) => APIProjectRelation::SecurityAdmin,
            ProjectAssignment::DataAdmin(_) => APIProjectRelation::DataAdmin,
            ProjectAssignment::RoleCreator(_) => APIProjectRelation::RoleCreator,
            ProjectAssignment::TagCreator(_) => APIProjectRelation::TagCreator,
            ProjectAssignment::Describe { .. } => APIProjectRelation::Describe,
            ProjectAssignment::Select { .. } => APIProjectRelation::Select,
            ProjectAssignment::Create { .. } => APIProjectRelation::Create,
            ProjectAssignment::Write { .. } => APIProjectRelation::Write,
            ProjectAssignment::Modify { .. } => APIProjectRelation::Modify,
        }
    }
}

#[derive(Copy, Debug, Clone, Eq, PartialEq, Serialize, Deserialize, EnumIter)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "open-api", schema(as=ProjectAction))]
pub(super) enum APIProjectAction {
    CreateWarehouse,
    Delete,
    Rename,
    ListWarehouses,
    CreateRole,
    ListRoles,
    SearchRoles,
    ReadAssignments,
    GrantRoleCreator,
    GrantTagCreator,
    GrantCreate,
    GrantDescribe,
    GrantWrite,
    GrantModify,
    GrantSelect,
    GrantProjectAdmin,
    GrantSecurityAdmin,
    GrantDataAdmin,
    GetEndpointStatistics,
}

#[derive(Copy, Debug, Clone, Eq, PartialEq, Serialize, Deserialize, EnumIter)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub(super) enum OpenFGAProjectAction {
    ReadAssignments,
    GrantRoleCreator,
    GrantTagCreator,
    GrantCreate,
    GrantDescribe,
    GrantWrite,
    GrantModify,
    GrantSelect,
    GrantProjectAdmin,
    GrantSecurityAdmin,
    GrantDataAdmin,
}

impl ReducedRelation for APIProjectRelation {
    type OpenFgaRelation = ProjectRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APIProjectRelation::ProjectAdmin => ProjectRelation::ProjectAdmin,
            APIProjectRelation::SecurityAdmin => ProjectRelation::SecurityAdmin,
            APIProjectRelation::DataAdmin => ProjectRelation::DataAdmin,
            APIProjectRelation::RoleCreator => ProjectRelation::RoleCreator,
            APIProjectRelation::TagCreator => ProjectRelation::TagCreator,
            APIProjectRelation::Describe => ProjectRelation::Describe,
            APIProjectRelation::Select => ProjectRelation::Select,
            APIProjectRelation::Create => ProjectRelation::Create,
            APIProjectRelation::Write => ProjectRelation::Write,
            APIProjectRelation::Modify => ProjectRelation::Modify,
        }
    }
}

impl ReducedRelation for APIProjectAction {
    type OpenFgaRelation = ProjectRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APIProjectAction::CreateWarehouse => ProjectRelation::CanCreateWarehouse,
            APIProjectAction::Delete => ProjectRelation::CanDelete,
            APIProjectAction::Rename => ProjectRelation::CanRename,
            APIProjectAction::ListWarehouses => ProjectRelation::CanListWarehouses,
            APIProjectAction::CreateRole => ProjectRelation::CanCreateRole,
            APIProjectAction::ListRoles => ProjectRelation::CanListRoles,
            APIProjectAction::SearchRoles => ProjectRelation::CanSearchRoles,
            APIProjectAction::ReadAssignments => ProjectRelation::CanReadAssignments,
            APIProjectAction::GrantRoleCreator => ProjectRelation::CanGrantRoleCreator,
            APIProjectAction::GrantTagCreator => ProjectRelation::CanGrantTagCreator,
            APIProjectAction::GrantCreate => ProjectRelation::CanGrantCreate,
            APIProjectAction::GrantDescribe => ProjectRelation::CanGrantDescribe,
            APIProjectAction::GrantWrite => ProjectRelation::CanGrantWrite,
            APIProjectAction::GrantModify => ProjectRelation::CanGrantModify,
            APIProjectAction::GrantSelect => ProjectRelation::CanGrantSelect,
            APIProjectAction::GrantProjectAdmin => ProjectRelation::CanGrantProjectAdmin,
            APIProjectAction::GrantSecurityAdmin => ProjectRelation::CanGrantSecurityAdmin,
            APIProjectAction::GrantDataAdmin => ProjectRelation::CanGrantDataAdmin,
            APIProjectAction::GetEndpointStatistics => ProjectRelation::CanGetEndpointStatistics,
        }
    }
}

impl ReducedRelation for CatalogProjectAction {
    type OpenFgaRelation = ProjectRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            CatalogProjectAction::CreateWarehouse { .. } => ProjectRelation::CanCreateWarehouse,
            CatalogProjectAction::Delete => ProjectRelation::CanDelete,
            CatalogProjectAction::Rename => ProjectRelation::CanRename,
            CatalogProjectAction::GetMetadata => ProjectRelation::CanGetMetadata,
            CatalogProjectAction::ListWarehouses => ProjectRelation::CanListWarehouses,
            CatalogProjectAction::IncludeInList => ProjectRelation::CanIncludeInList,
            CatalogProjectAction::CreateRole { .. } => ProjectRelation::CanCreateRole,
            CatalogProjectAction::ListRoles => ProjectRelation::CanListRoles,
            CatalogProjectAction::SearchRoles => ProjectRelation::CanSearchRoles,
            CatalogProjectAction::CreateTag { .. } => ProjectRelation::CanCreateTag,
            CatalogProjectAction::ListTags => ProjectRelation::CanListTags,
            CatalogProjectAction::CreateConnection { .. } => ProjectRelation::CanCreateConnection,
            CatalogProjectAction::ListConnections => ProjectRelation::CanListConnections,
            CatalogProjectAction::GetEndpointStatistics => {
                ProjectRelation::CanGetEndpointStatistics
            }
            CatalogProjectAction::ModifyTaskQueueConfig => {
                ProjectRelation::CanModifyTaskQueueConfig
            }
            CatalogProjectAction::GetTaskQueueConfig => ProjectRelation::CanGetTaskQueueConfig,
            CatalogProjectAction::GetProjectTasks => ProjectRelation::CanGetProjectTasks,
            CatalogProjectAction::ControlProjectTasks => ProjectRelation::CanControlProjectTasks,
            // Same permission as `APIProjectAction::ReadAssignments`; see the
            // grant/assignment naming note at the top of this file. The project-wide
            // listing asks the subtree read before answering 501; both are answered at the
            // project grant-read bar.
            CatalogProjectAction::ReadGrants | CatalogProjectAction::ReadSubtreeGrants { .. } => {
                ProjectRelation::CanReadAssignments
            }
        }
    }
}

impl ReducedRelation for OpenFGAProjectAction {
    type OpenFgaRelation = ProjectRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            OpenFGAProjectAction::ReadAssignments => ProjectRelation::CanReadAssignments,
            OpenFGAProjectAction::GrantRoleCreator => ProjectRelation::CanGrantRoleCreator,
            OpenFGAProjectAction::GrantTagCreator => ProjectRelation::CanGrantTagCreator,
            OpenFGAProjectAction::GrantCreate => ProjectRelation::CanGrantCreate,
            OpenFGAProjectAction::GrantDescribe => ProjectRelation::CanGrantDescribe,
            OpenFGAProjectAction::GrantWrite => ProjectRelation::CanGrantWrite,
            OpenFGAProjectAction::GrantModify => ProjectRelation::CanGrantModify,
            OpenFGAProjectAction::GrantSelect => ProjectRelation::CanGrantSelect,
            OpenFGAProjectAction::GrantProjectAdmin => ProjectRelation::CanGrantProjectAdmin,
            OpenFGAProjectAction::GrantSecurityAdmin => ProjectRelation::CanGrantSecurityAdmin,
            OpenFGAProjectAction::GrantDataAdmin => ProjectRelation::CanGrantDataAdmin,
        }
    }
}

#[derive(
    Copy,
    Debug,
    Clone,
    strum_macros::Display,
    Hash,
    Eq,
    PartialEq,
    EnumIter,
    strum_macros::VariantNames,
    strum_macros::EnumCount,
)]
#[strum(serialize_all = "snake_case")]
pub enum WarehouseRelation {
    // -- Hierarchical relations --
    Project,
    Namespace,
    // -- Managed relations --
    _ManagedAccess,
    // -- Direct relations --
    Ownership,
    PassGrants,
    ManageGrants,
    Describe,
    Select,
    Create,
    /// The write tier.
    Write,
    Modify,
    ManageTags,
    // -- Actions --
    CanCreateNamespace,
    CanDelete,
    CanUpdateStorage,
    CanUpdateStorageCredential,
    CanGetMetadata,
    CanGetConfig,
    CanListNamespaces,
    CanListEverything,
    CanModifySoftDeletion,
    CanUse,
    CanIncludeInList,
    CanDeactivate,
    CanActivate,
    CanRename,
    CanListDeletedTabulars,
    CanManageTags,
    CanAcceptMovedNamespace,
    CanReadAssignments,
    CanReadSubtreeAssignments,
    CanRevokeSubtreeAssignments,
    CanGrantCreate,
    CanGrantDescribe,
    CanGrantWrite,
    CanGrantModify,
    CanGrantSelect,
    CanGrantPassGrants,
    CanGrantManageGrants,
    CanGrantManageTags,
    CanChangeOwnership,
    CanSetManagedAccess,
    CanGetTaskQueueConfig,
    CanModifyTaskQueueConfig,
    CanGetAllTasks,
    CanControlAllTasks,
    CanSetProtection,
    CanSetFormatVersionPolicy,
    CanGetEndpointStatistics,
    CanRegisterTable,
    CanRegisterView,
    // -- Revoke actions --
    CanRevokeCreate,
    CanRevokeDescribe,
    CanRevokeWrite,
    CanRevokeModify,
    CanRevokeSelect,
}
impl WarehouseAction for WarehouseRelation {}

impl ReadsGrants for WarehouseRelation {
    fn reads_grants(&self) -> bool {
        matches!(
            self,
            Self::CanReadAssignments | Self::CanReadSubtreeAssignments
        )
    }
}

impl OpenFgaRelation for WarehouseRelation {}

impl From<CatalogWarehouseAction> for WarehouseRelation {
    fn from(action: CatalogWarehouseAction) -> Self {
        action.to_openfga()
    }
}

#[derive(Debug, Clone, Deserialize, Copy, Eq, PartialEq, EnumIter, EnumString, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "open-api", schema(as=WarehouseRelation))]
pub(super) enum APIWarehouseRelation {
    Ownership,
    PassGrants,
    ManageGrants,
    Describe,
    Select,
    Create,
    Write,
    Modify,
    ManageTags,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum WarehouseAssignment {
    #[cfg_attr(feature = "open-api", schema(title = "WarehouseAssignmentOwnership"))]
    Ownership(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "WarehouseAssignmentPassGrants"))]
    PassGrants(UserOrRole),
    #[cfg_attr(
        feature = "open-api",
        schema(title = "WarehouseAssignmentManageGrants")
    )]
    ManageGrants(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "WarehouseAssignmentDescribe"))]
    Describe(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "WarehouseAssignmentSelect"))]
    Select(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "WarehouseAssignmentCreate"))]
    Create(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "WarehouseAssignmentWrite"))]
    Write(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "WarehouseAssignmentModify"))]
    Modify(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "WarehouseAssignmentManageTags"))]
    ManageTags(UserOrRole),
}

impl GrantableRelation for APIWarehouseRelation {
    fn grant_relation(&self) -> WarehouseRelation {
        match self {
            APIWarehouseRelation::Ownership => WarehouseRelation::CanChangeOwnership,
            APIWarehouseRelation::PassGrants => WarehouseRelation::CanGrantPassGrants,
            APIWarehouseRelation::ManageGrants => WarehouseRelation::CanGrantManageGrants,
            APIWarehouseRelation::Describe => WarehouseRelation::CanGrantDescribe,
            APIWarehouseRelation::Select => WarehouseRelation::CanGrantSelect,
            APIWarehouseRelation::Create => WarehouseRelation::CanGrantCreate,
            APIWarehouseRelation::Write => WarehouseRelation::CanGrantWrite,
            APIWarehouseRelation::Modify => WarehouseRelation::CanGrantModify,
            APIWarehouseRelation::ManageTags => WarehouseRelation::CanGrantManageTags,
        }
    }
}

impl Assignment for WarehouseAssignment {
    type Relation = APIWarehouseRelation;

    fn try_from_user(
        user: &str,
        relation: &Self::Relation,
    ) -> Result<Self, ParseOpenFgaEntityError> {
        match relation {
            APIWarehouseRelation::Ownership => {
                UserOrRole::parse_from_openfga(user).map(WarehouseAssignment::Ownership)
            }
            APIWarehouseRelation::PassGrants => {
                UserOrRole::parse_from_openfga(user).map(WarehouseAssignment::PassGrants)
            }
            APIWarehouseRelation::ManageGrants => {
                UserOrRole::parse_from_openfga(user).map(WarehouseAssignment::ManageGrants)
            }
            APIWarehouseRelation::Describe => {
                UserOrRole::parse_from_openfga(user).map(WarehouseAssignment::Describe)
            }
            APIWarehouseRelation::Select => {
                UserOrRole::parse_from_openfga(user).map(WarehouseAssignment::Select)
            }
            APIWarehouseRelation::Create => {
                UserOrRole::parse_from_openfga(user).map(WarehouseAssignment::Create)
            }
            APIWarehouseRelation::Write => {
                UserOrRole::parse_from_openfga(user).map(WarehouseAssignment::Write)
            }
            APIWarehouseRelation::Modify => {
                UserOrRole::parse_from_openfga(user).map(WarehouseAssignment::Modify)
            }
            APIWarehouseRelation::ManageTags => {
                UserOrRole::parse_from_openfga(user).map(WarehouseAssignment::ManageTags)
            }
        }
    }

    fn openfga_user(&self) -> String {
        match self {
            WarehouseAssignment::Ownership(user)
            | WarehouseAssignment::PassGrants(user)
            | WarehouseAssignment::Describe(user)
            | WarehouseAssignment::Select(user)
            | WarehouseAssignment::Create(user)
            | WarehouseAssignment::Write(user)
            | WarehouseAssignment::Modify(user)
            | WarehouseAssignment::ManageGrants(user)
            | WarehouseAssignment::ManageTags(user) => user.to_openfga(),
        }
    }

    fn relation(&self) -> Self::Relation {
        match self {
            WarehouseAssignment::Ownership(_) => APIWarehouseRelation::Ownership,
            WarehouseAssignment::PassGrants { .. } => APIWarehouseRelation::PassGrants,
            WarehouseAssignment::ManageGrants { .. } => APIWarehouseRelation::ManageGrants,
            WarehouseAssignment::Describe { .. } => APIWarehouseRelation::Describe,
            WarehouseAssignment::Select { .. } => APIWarehouseRelation::Select,
            WarehouseAssignment::Create { .. } => APIWarehouseRelation::Create,
            WarehouseAssignment::Write { .. } => APIWarehouseRelation::Write,
            WarehouseAssignment::Modify { .. } => APIWarehouseRelation::Modify,
            WarehouseAssignment::ManageTags { .. } => APIWarehouseRelation::ManageTags,
        }
    }
}

#[derive(Copy, Debug, Clone, Hash, Eq, PartialEq, Serialize, Deserialize, EnumIter)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "open-api", schema(as=WarehouseAction))]
pub(super) enum APIWarehouseAction {
    CreateNamespace,
    /// May accept a namespace being moved in at the warehouse root.
    AcceptMovedNamespace,
    Delete,
    ModifyStorage,
    ModifyStorageCredential,
    GetConfig,
    GetMetadata,
    ListNamespaces,
    IncludeInList,
    Deactivate,
    Activate,
    Rename,
    ListDeletedTabulars,
    ReadAssignments,
    GrantCreate,
    GrantDescribe,
    GrantWrite,
    GrantModify,
    GrantSelect,
    GrantPassGrants,
    GrantManageGrants,
    GrantManageTags,
    ChangeOwnership,
    GetAllTasks,
    ControlAllTasks,
    SetProtection,
    SetFormatVersionPolicy,
    GetEndpointStatistics,
}

#[derive(Copy, Debug, Clone, Eq, PartialEq, Serialize, Deserialize, EnumIter)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub(super) enum OpenFGAWarehouseAction {
    ReadAssignments,
    GrantCreate,
    GrantDescribe,
    GrantWrite,
    GrantModify,
    GrantSelect,
    GrantPassGrants,
    GrantManageGrants,
    GrantManageTags,
    ChangeOwnership,
}

impl ReducedRelation for APIWarehouseRelation {
    type OpenFgaRelation = WarehouseRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APIWarehouseRelation::Ownership => WarehouseRelation::Ownership,
            APIWarehouseRelation::PassGrants => WarehouseRelation::PassGrants,
            APIWarehouseRelation::ManageGrants => WarehouseRelation::ManageGrants,
            APIWarehouseRelation::Describe => WarehouseRelation::Describe,
            APIWarehouseRelation::Select => WarehouseRelation::Select,
            APIWarehouseRelation::Create => WarehouseRelation::Create,
            APIWarehouseRelation::Write => WarehouseRelation::Write,
            APIWarehouseRelation::Modify => WarehouseRelation::Modify,
            APIWarehouseRelation::ManageTags => WarehouseRelation::ManageTags,
        }
    }
}

impl ReducedRelation for APIWarehouseAction {
    type OpenFgaRelation = WarehouseRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APIWarehouseAction::CreateNamespace => WarehouseRelation::CanCreateNamespace,
            APIWarehouseAction::AcceptMovedNamespace => WarehouseRelation::CanAcceptMovedNamespace,
            APIWarehouseAction::Delete => WarehouseRelation::CanDelete,
            APIWarehouseAction::ModifyStorage => WarehouseRelation::CanUpdateStorage,
            APIWarehouseAction::ModifyStorageCredential => {
                WarehouseRelation::CanUpdateStorageCredential
            }
            APIWarehouseAction::GetMetadata => WarehouseRelation::CanGetMetadata,
            APIWarehouseAction::GetConfig => WarehouseRelation::CanGetConfig,
            APIWarehouseAction::ListNamespaces => WarehouseRelation::CanListNamespaces,
            APIWarehouseAction::IncludeInList => WarehouseRelation::CanIncludeInList,
            APIWarehouseAction::Deactivate => WarehouseRelation::CanDeactivate,
            APIWarehouseAction::Activate => WarehouseRelation::CanActivate,
            APIWarehouseAction::Rename => WarehouseRelation::CanRename,
            APIWarehouseAction::ListDeletedTabulars => WarehouseRelation::CanListDeletedTabulars,
            APIWarehouseAction::ReadAssignments => WarehouseRelation::CanReadAssignments,
            APIWarehouseAction::GrantCreate => WarehouseRelation::CanGrantCreate,
            APIWarehouseAction::GrantDescribe => WarehouseRelation::CanGrantDescribe,
            APIWarehouseAction::GrantWrite => WarehouseRelation::CanGrantWrite,
            APIWarehouseAction::GrantModify => WarehouseRelation::CanGrantModify,
            APIWarehouseAction::GrantSelect => WarehouseRelation::CanGrantSelect,
            APIWarehouseAction::GrantPassGrants => WarehouseRelation::CanGrantPassGrants,
            APIWarehouseAction::GrantManageGrants => WarehouseRelation::CanGrantManageGrants,
            APIWarehouseAction::GrantManageTags => WarehouseRelation::CanGrantManageTags,
            APIWarehouseAction::ChangeOwnership => WarehouseRelation::CanChangeOwnership,
            APIWarehouseAction::GetAllTasks => WarehouseRelation::CanGetAllTasks,
            APIWarehouseAction::ControlAllTasks => WarehouseRelation::CanControlAllTasks,
            APIWarehouseAction::SetProtection => WarehouseRelation::CanSetProtection,
            APIWarehouseAction::SetFormatVersionPolicy => {
                WarehouseRelation::CanSetFormatVersionPolicy
            }
            APIWarehouseAction::GetEndpointStatistics => {
                WarehouseRelation::CanGetEndpointStatistics
            }
        }
    }
}

impl ReducedRelation for CatalogWarehouseAction {
    type OpenFgaRelation = WarehouseRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            CatalogWarehouseAction::CreateNamespace { .. } => WarehouseRelation::CanCreateNamespace,
            CatalogWarehouseAction::AcceptMovedNamespace { .. } => {
                WarehouseRelation::CanAcceptMovedNamespace
            }
            CatalogWarehouseAction::Delete { .. } => WarehouseRelation::CanDelete,
            CatalogWarehouseAction::UpdateStorage => WarehouseRelation::CanUpdateStorage,
            CatalogWarehouseAction::UpdateStorageCredential => {
                WarehouseRelation::CanUpdateStorageCredential
            }
            CatalogWarehouseAction::ManageTags => WarehouseRelation::CanManageTags,
            CatalogWarehouseAction::GetMetadata => WarehouseRelation::CanGetMetadata,
            CatalogWarehouseAction::GetConfig => WarehouseRelation::CanGetConfig,
            CatalogWarehouseAction::ListNamespaces => WarehouseRelation::CanListNamespaces,
            CatalogWarehouseAction::ListEverything => WarehouseRelation::CanListEverything,
            CatalogWarehouseAction::ModifySoftDeletion => WarehouseRelation::CanModifySoftDeletion,
            CatalogWarehouseAction::Use => WarehouseRelation::CanUse,
            CatalogWarehouseAction::IncludeInList => WarehouseRelation::CanIncludeInList,
            CatalogWarehouseAction::Deactivate => WarehouseRelation::CanDeactivate,
            CatalogWarehouseAction::Activate => WarehouseRelation::CanActivate,
            CatalogWarehouseAction::Rename => WarehouseRelation::CanRename,
            CatalogWarehouseAction::ListDeletedTabulars => {
                WarehouseRelation::CanListDeletedTabulars
            }
            CatalogWarehouseAction::GetTaskQueueConfig => WarehouseRelation::CanGetTaskQueueConfig,
            CatalogWarehouseAction::ModifyTaskQueueConfig => {
                WarehouseRelation::CanModifyTaskQueueConfig
            }
            CatalogWarehouseAction::GetAllTasks => WarehouseRelation::CanGetAllTasks,
            CatalogWarehouseAction::ControlAllTasks => WarehouseRelation::CanControlAllTasks,
            CatalogWarehouseAction::SetProtection => WarehouseRelation::CanSetProtection,
            CatalogWarehouseAction::SetFormatVersionPolicy => {
                WarehouseRelation::CanSetFormatVersionPolicy
            }
            CatalogWarehouseAction::GetEndpointStatistics => {
                WarehouseRelation::CanGetEndpointStatistics
            }
            CatalogWarehouseAction::RegisterTable => WarehouseRelation::CanRegisterTable,
            CatalogWarehouseAction::RegisterView => WarehouseRelation::CanRegisterView,
            // Same permission as `APIWarehouseAction::ReadAssignments`; see the
            // grant/assignment naming note at the top of this file.
            CatalogWarehouseAction::ReadGrants => WarehouseRelation::CanReadAssignments,
            CatalogWarehouseAction::ReadSubtreeGrants { .. } => {
                WarehouseRelation::CanReadSubtreeAssignments
            }
            CatalogWarehouseAction::RevokeSubtreeGrants { .. } => {
                WarehouseRelation::CanRevokeSubtreeAssignments
            }
        }
    }
}

impl ReducedRelation for OpenFGAWarehouseAction {
    type OpenFgaRelation = WarehouseRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            OpenFGAWarehouseAction::ReadAssignments => WarehouseRelation::CanReadAssignments,
            OpenFGAWarehouseAction::GrantCreate => WarehouseRelation::CanGrantCreate,
            OpenFGAWarehouseAction::GrantDescribe => WarehouseRelation::CanGrantDescribe,
            OpenFGAWarehouseAction::GrantWrite => WarehouseRelation::CanGrantWrite,
            OpenFGAWarehouseAction::GrantModify => WarehouseRelation::CanGrantModify,
            OpenFGAWarehouseAction::GrantSelect => WarehouseRelation::CanGrantSelect,
            OpenFGAWarehouseAction::GrantPassGrants => WarehouseRelation::CanGrantPassGrants,
            OpenFGAWarehouseAction::GrantManageGrants => WarehouseRelation::CanGrantManageGrants,
            OpenFGAWarehouseAction::GrantManageTags => WarehouseRelation::CanGrantManageTags,
            OpenFGAWarehouseAction::ChangeOwnership => WarehouseRelation::CanChangeOwnership,
        }
    }
}

#[derive(
    Debug,
    Copy,
    Clone,
    Hash,
    Eq,
    PartialEq,
    strum_macros::Display,
    EnumIter,
    strum_macros::VariantNames,
    strum_macros::EnumCount,
)]
#[strum(serialize_all = "snake_case")]
pub enum NamespaceRelation {
    // -- Hierarchical relations --
    Parent,
    Child,
    // -- Managed relations --
    ManagedAccess,
    ManagedAccessInheritance,
    // -- Direct relations --
    Ownership,
    PassGrants,
    ManageGrants,
    Describe,
    Select,
    Create,
    /// The write tier.
    Write,
    Modify,
    ManageTags,
    // -- Actions --
    CanCreateTable,
    CanCreateView,
    CanCreateNamespace,
    CanDelete,
    CanUpdateProperties,
    CanGetMetadata,
    CanListTables,
    CanListViews,
    CanListNamespaces,
    CanCreateGenericTable,
    CanListGenericTables,
    CanListEverything,
    CanIncludeInList,
    CanManageTags,
    CanReadAssignments,
    CanReadSubtreeAssignments,
    CanRevokeSubtreeAssignments,
    CanGrantCreate,
    CanGrantDescribe,
    CanGrantWrite,
    CanGrantModify,
    CanGrantSelect,
    CanGrantPassGrants,
    CanGrantManageGrants,
    CanGrantManageTags,
    CanChangeOwnership,
    CanSetManagedAccess,
    CanSetProtection,
    CanMove,
    CanAcceptMovedNamespace,
    CanAcceptMovedTabular,
    // -- Revoke actions --
    CanRevokeCreate,
    CanRevokeDescribe,
    CanRevokeWrite,
    CanRevokeModify,
    CanRevokeSelect,
}

impl OpenFgaRelation for NamespaceRelation {}
impl NamespaceAction for NamespaceRelation {}

impl ReadsGrants for NamespaceRelation {
    fn reads_grants(&self) -> bool {
        matches!(
            self,
            Self::CanReadAssignments | Self::CanReadSubtreeAssignments
        )
    }
}

impl From<CatalogNamespaceAction> for NamespaceRelation {
    fn from(action: CatalogNamespaceAction) -> Self {
        action.to_openfga()
    }
}

impl From<&CatalogNamespaceAction> for NamespaceRelation {
    fn from(action: &CatalogNamespaceAction) -> Self {
        action.to_openfga()
    }
}

#[derive(Debug, Clone, Deserialize, Copy, Eq, PartialEq, EnumIter, EnumString, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "open-api", schema(as=NamespaceRelation))]
pub(super) enum APINamespaceRelation {
    Ownership,
    PassGrants,
    ManageGrants,
    Describe,
    Select,
    Create,
    Write,
    Modify,
    ManageTags,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum NamespaceAssignment {
    #[cfg_attr(feature = "open-api", schema(title = "NamespaceAssignmentOwnership"))]
    Ownership(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "NamespaceAssignmentPassGrants"))]
    PassGrants(UserOrRole),
    #[cfg_attr(
        feature = "open-api",
        schema(title = "NamespaceAssignmentManageGrants")
    )]
    ManageGrants(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "NamespaceAssignmentDescribe"))]
    Describe(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "NamespaceAssignmentSelect"))]
    Select(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "NamespaceAssignmentCreate"))]
    Create(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "NamespaceAssignmentWrite"))]
    Write(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "NamespaceAssignmentModify"))]
    Modify(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "NamespaceAssignmentManageTags"))]
    ManageTags(UserOrRole),
}

impl GrantableRelation for APINamespaceRelation {
    fn grant_relation(&self) -> NamespaceRelation {
        match self {
            APINamespaceRelation::Ownership => NamespaceRelation::CanChangeOwnership,
            APINamespaceRelation::PassGrants => NamespaceRelation::CanGrantPassGrants,
            APINamespaceRelation::ManageGrants => NamespaceRelation::CanGrantManageGrants,
            APINamespaceRelation::Describe => NamespaceRelation::CanGrantDescribe,
            APINamespaceRelation::Select => NamespaceRelation::CanGrantSelect,
            APINamespaceRelation::Create => NamespaceRelation::CanGrantCreate,
            APINamespaceRelation::Write => NamespaceRelation::CanGrantWrite,
            APINamespaceRelation::Modify => NamespaceRelation::CanGrantModify,
            APINamespaceRelation::ManageTags => NamespaceRelation::CanGrantManageTags,
        }
    }
}

impl Assignment for NamespaceAssignment {
    type Relation = APINamespaceRelation;

    fn try_from_user(
        user: &str,
        relation: &Self::Relation,
    ) -> Result<Self, ParseOpenFgaEntityError> {
        match relation {
            APINamespaceRelation::Ownership => {
                UserOrRole::parse_from_openfga(user).map(NamespaceAssignment::Ownership)
            }
            APINamespaceRelation::PassGrants => {
                UserOrRole::parse_from_openfga(user).map(NamespaceAssignment::PassGrants)
            }
            APINamespaceRelation::ManageGrants => {
                UserOrRole::parse_from_openfga(user).map(NamespaceAssignment::ManageGrants)
            }
            APINamespaceRelation::Describe => {
                UserOrRole::parse_from_openfga(user).map(NamespaceAssignment::Describe)
            }
            APINamespaceRelation::Select => {
                UserOrRole::parse_from_openfga(user).map(NamespaceAssignment::Select)
            }
            APINamespaceRelation::Create => {
                UserOrRole::parse_from_openfga(user).map(NamespaceAssignment::Create)
            }
            APINamespaceRelation::Write => {
                UserOrRole::parse_from_openfga(user).map(NamespaceAssignment::Write)
            }
            APINamespaceRelation::Modify => {
                UserOrRole::parse_from_openfga(user).map(NamespaceAssignment::Modify)
            }
            APINamespaceRelation::ManageTags => {
                UserOrRole::parse_from_openfga(user).map(NamespaceAssignment::ManageTags)
            }
        }
    }

    fn openfga_user(&self) -> String {
        match self {
            NamespaceAssignment::Ownership(user)
            | NamespaceAssignment::PassGrants(user)
            | NamespaceAssignment::ManageGrants(user)
            | NamespaceAssignment::Describe(user)
            | NamespaceAssignment::Select(user)
            | NamespaceAssignment::Create(user)
            | NamespaceAssignment::Write(user)
            | NamespaceAssignment::Modify(user)
            | NamespaceAssignment::ManageTags(user) => user.to_openfga(),
        }
    }

    fn relation(&self) -> Self::Relation {
        match self {
            NamespaceAssignment::Ownership(_) => APINamespaceRelation::Ownership,
            NamespaceAssignment::PassGrants { .. } => APINamespaceRelation::PassGrants,
            NamespaceAssignment::ManageGrants { .. } => APINamespaceRelation::ManageGrants,
            NamespaceAssignment::Describe { .. } => APINamespaceRelation::Describe,
            NamespaceAssignment::Select { .. } => APINamespaceRelation::Select,
            NamespaceAssignment::Create { .. } => APINamespaceRelation::Create,
            NamespaceAssignment::Write { .. } => APINamespaceRelation::Write,
            NamespaceAssignment::Modify { .. } => APINamespaceRelation::Modify,
            NamespaceAssignment::ManageTags { .. } => APINamespaceRelation::ManageTags,
        }
    }
}

#[derive(Copy, Debug, Clone, Eq, PartialEq, Serialize, Deserialize, EnumIter)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=NamespaceAction))]
#[serde(rename_all = "snake_case")]
pub(super) enum APINamespaceAction {
    CreateTable,
    CreateView,
    CreateGenericTable,
    CreateNamespace,
    Delete,
    /// May move this namespace elsewhere in the hierarchy.
    Move,
    /// May accept a namespace being moved in as a child of this namespace.
    AcceptMovedNamespace,
    /// May accept a table, view or generic table being moved in from another namespace.
    AcceptMovedTabular,
    UpdateProperties,
    GetMetadata,
    ReadAssignments,
    GrantCreate,
    GrantDescribe,
    GrantWrite,
    GrantModify,
    GrantSelect,
    GrantPassGrants,
    GrantManageGrants,
    GrantManageTags,
    SetProtection,
}

#[derive(Copy, Debug, Clone, Eq, PartialEq, Serialize, Deserialize, EnumIter)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub(super) enum OpenFGANamespaceAction {
    ReadAssignments,
    GrantCreate,
    GrantDescribe,
    GrantWrite,
    GrantModify,
    GrantSelect,
    GrantPassGrants,
    GrantManageGrants,
    GrantManageTags,
}

impl ReducedRelation for APINamespaceRelation {
    type OpenFgaRelation = NamespaceRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APINamespaceRelation::Ownership => NamespaceRelation::Ownership,
            APINamespaceRelation::PassGrants => NamespaceRelation::PassGrants,
            APINamespaceRelation::ManageGrants => NamespaceRelation::ManageGrants,
            APINamespaceRelation::Describe => NamespaceRelation::Describe,
            APINamespaceRelation::Select => NamespaceRelation::Select,
            APINamespaceRelation::Create => NamespaceRelation::Create,
            APINamespaceRelation::Write => NamespaceRelation::Write,
            APINamespaceRelation::Modify => NamespaceRelation::Modify,
            APINamespaceRelation::ManageTags => NamespaceRelation::ManageTags,
        }
    }
}

impl ReducedRelation for APINamespaceAction {
    type OpenFgaRelation = NamespaceRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APINamespaceAction::CreateTable => NamespaceRelation::CanCreateTable,
            APINamespaceAction::CreateView => NamespaceRelation::CanCreateView,
            APINamespaceAction::CreateGenericTable => NamespaceRelation::CanCreateGenericTable,
            APINamespaceAction::CreateNamespace => NamespaceRelation::CanCreateNamespace,
            APINamespaceAction::Delete => NamespaceRelation::CanDelete,
            APINamespaceAction::Move => NamespaceRelation::CanMove,
            APINamespaceAction::AcceptMovedNamespace => NamespaceRelation::CanAcceptMovedNamespace,
            APINamespaceAction::AcceptMovedTabular => NamespaceRelation::CanAcceptMovedTabular,
            APINamespaceAction::UpdateProperties => NamespaceRelation::CanUpdateProperties,
            APINamespaceAction::GetMetadata => NamespaceRelation::CanGetMetadata,
            APINamespaceAction::ReadAssignments => NamespaceRelation::CanReadAssignments,
            APINamespaceAction::GrantCreate => NamespaceRelation::CanGrantCreate,
            APINamespaceAction::GrantDescribe => NamespaceRelation::CanGrantDescribe,
            APINamespaceAction::GrantWrite => NamespaceRelation::CanGrantWrite,
            APINamespaceAction::GrantModify => NamespaceRelation::CanGrantModify,
            APINamespaceAction::GrantSelect => NamespaceRelation::CanGrantSelect,
            APINamespaceAction::GrantPassGrants => NamespaceRelation::CanGrantPassGrants,
            APINamespaceAction::GrantManageGrants => NamespaceRelation::CanGrantManageGrants,
            APINamespaceAction::GrantManageTags => NamespaceRelation::CanGrantManageTags,
            APINamespaceAction::SetProtection => NamespaceRelation::CanSetProtection,
        }
    }
}

impl ReducedRelation for CatalogNamespaceAction {
    type OpenFgaRelation = NamespaceRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            CatalogNamespaceAction::CreateTable { .. } => NamespaceRelation::CanCreateTable,
            CatalogNamespaceAction::CreateView { .. } => NamespaceRelation::CanCreateView,
            CatalogNamespaceAction::CreateNamespace { .. } => NamespaceRelation::CanCreateNamespace,
            CatalogNamespaceAction::Delete { .. } => NamespaceRelation::CanDelete,
            CatalogNamespaceAction::Move { .. } => NamespaceRelation::CanMove,
            CatalogNamespaceAction::AcceptMovedNamespace { .. } => {
                NamespaceRelation::CanAcceptMovedNamespace
            }
            CatalogNamespaceAction::AcceptMovedTabular { .. } => {
                NamespaceRelation::CanAcceptMovedTabular
            }
            CatalogNamespaceAction::UpdateProperties { .. } => {
                NamespaceRelation::CanUpdateProperties
            }
            CatalogNamespaceAction::ManageTags => NamespaceRelation::CanManageTags,
            CatalogNamespaceAction::GetMetadata => NamespaceRelation::CanGetMetadata,
            CatalogNamespaceAction::ListTables => NamespaceRelation::CanListTables,
            CatalogNamespaceAction::ListViews => NamespaceRelation::CanListViews,
            CatalogNamespaceAction::ListEverything => NamespaceRelation::CanListEverything,
            CatalogNamespaceAction::ListNamespaces => NamespaceRelation::CanListNamespaces,
            CatalogNamespaceAction::SetProtection => NamespaceRelation::CanSetProtection,
            CatalogNamespaceAction::IncludeInList => NamespaceRelation::CanIncludeInList,
            CatalogNamespaceAction::CreateGenericTable { .. } => {
                NamespaceRelation::CanCreateGenericTable
            }
            CatalogNamespaceAction::ListGenericTables => NamespaceRelation::CanListGenericTables,
            // Same permission as `APINamespaceAction::ReadAssignments`; see the
            // grant/assignment naming note at the top of this file.
            CatalogNamespaceAction::ReadGrants => NamespaceRelation::CanReadAssignments,
            CatalogNamespaceAction::ReadSubtreeGrants { .. } => {
                NamespaceRelation::CanReadSubtreeAssignments
            }
            CatalogNamespaceAction::RevokeSubtreeGrants { .. } => {
                NamespaceRelation::CanRevokeSubtreeAssignments
            }
        }
    }
}

impl ReducedRelation for OpenFGANamespaceAction {
    type OpenFgaRelation = NamespaceRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            OpenFGANamespaceAction::ReadAssignments => NamespaceRelation::CanReadAssignments,
            OpenFGANamespaceAction::GrantCreate => NamespaceRelation::CanGrantCreate,
            OpenFGANamespaceAction::GrantDescribe => NamespaceRelation::CanGrantDescribe,
            OpenFGANamespaceAction::GrantWrite => NamespaceRelation::CanGrantWrite,
            OpenFGANamespaceAction::GrantModify => NamespaceRelation::CanGrantModify,
            OpenFGANamespaceAction::GrantSelect => NamespaceRelation::CanGrantSelect,
            OpenFGANamespaceAction::GrantPassGrants => NamespaceRelation::CanGrantPassGrants,
            OpenFGANamespaceAction::GrantManageGrants => NamespaceRelation::CanGrantManageGrants,
            OpenFGANamespaceAction::GrantManageTags => NamespaceRelation::CanGrantManageTags,
        }
    }
}

#[derive(
    Debug,
    Copy,
    Clone,
    Hash,
    Eq,
    PartialEq,
    strum_macros::Display,
    EnumIter,
    strum_macros::VariantNames,
    strum_macros::EnumCount,
)]
#[strum(serialize_all = "snake_case")]
pub enum TableRelation {
    // -- Hierarchical relations --
    Parent,
    // -- Direct relations --
    Ownership,
    PassGrants,
    ManageGrants,
    Describe,
    Select,
    /// The write tier.
    Write,
    Modify,
    ManageTags,
    // -- Actions --
    CanDrop,
    CanWriteData,
    CanReadData,
    CanGetMetadata,
    CanCommit,
    CanRename,
    CanMove,
    CanIncludeInList,
    CanManageTags,
    CanReadAssignments,
    CanGrantPassGrants,
    CanGrantManageGrants,
    CanGrantDescribe,
    CanGrantSelect,
    CanGrantWrite,
    CanGrantModify,
    CanGrantManageTags,
    CanChangeOwnership,
    CanUndrop,
    CanGetTasks,
    CanControlTasks,
    CanSetProtection,
    // -- Revoke actions --
    CanRevokeDescribe,
    CanRevokeWrite,
    CanRevokeModify,
    CanRevokeSelect,
}

impl ReadsGrants for TableRelation {
    fn reads_grants(&self) -> bool {
        matches!(self, Self::CanReadAssignments)
    }
}

impl TableAction for TableRelation {
    fn is_data_plane(&self) -> bool {
        matches!(self, Self::CanReadData | Self::CanWriteData)
    }
}
impl OpenFgaRelation for TableRelation {}

impl From<CatalogTableAction> for TableRelation {
    fn from(action: CatalogTableAction) -> Self {
        action.to_openfga()
    }
}

impl From<&CatalogTableAction> for TableRelation {
    fn from(action: &CatalogTableAction) -> Self {
        action.to_openfga()
    }
}

#[derive(Debug, Clone, Deserialize, Copy, Eq, PartialEq, EnumIter, EnumString, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "open-api", schema(as=TableRelation))]
pub(super) enum APITableRelation {
    Ownership,
    PassGrants,
    ManageGrants,
    Describe,
    Select,
    Write,
    Modify,
    ManageTags,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum TableAssignment {
    #[cfg_attr(feature = "open-api", schema(title = "TableAssignmentOwnership"))]
    Ownership(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "TableAssignmentPassGrants"))]
    PassGrants(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "TableAssignmentManageGrants"))]
    ManageGrants(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "TableAssignmentDescribe"))]
    Describe(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "TableAssignmentSelect"))]
    Select(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "TableAssignmentWrite"))]
    Write(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "TableAssignmentModify"))]
    Modify(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "TableAssignmentManageTags"))]
    ManageTags(UserOrRole),
}

impl GrantableRelation for APITableRelation {
    fn grant_relation(&self) -> TableRelation {
        match self {
            APITableRelation::Ownership => TableRelation::CanChangeOwnership,
            APITableRelation::PassGrants => TableRelation::CanGrantPassGrants,
            APITableRelation::ManageGrants => TableRelation::CanGrantManageGrants,
            APITableRelation::Describe => TableRelation::CanGrantDescribe,
            APITableRelation::Select => TableRelation::CanGrantSelect,
            APITableRelation::Write => TableRelation::CanGrantWrite,
            APITableRelation::Modify => TableRelation::CanGrantModify,
            APITableRelation::ManageTags => TableRelation::CanGrantManageTags,
        }
    }
}

impl Assignment for TableAssignment {
    type Relation = APITableRelation;

    fn try_from_user(
        user: &str,
        relation: &Self::Relation,
    ) -> Result<Self, ParseOpenFgaEntityError> {
        match relation {
            APITableRelation::Ownership => {
                UserOrRole::parse_from_openfga(user).map(TableAssignment::Ownership)
            }
            APITableRelation::PassGrants => {
                UserOrRole::parse_from_openfga(user).map(TableAssignment::PassGrants)
            }
            APITableRelation::ManageGrants => {
                UserOrRole::parse_from_openfga(user).map(TableAssignment::ManageGrants)
            }
            APITableRelation::Describe => {
                UserOrRole::parse_from_openfga(user).map(TableAssignment::Describe)
            }
            APITableRelation::Select => {
                UserOrRole::parse_from_openfga(user).map(TableAssignment::Select)
            }
            APITableRelation::Write => {
                UserOrRole::parse_from_openfga(user).map(TableAssignment::Write)
            }
            APITableRelation::Modify => {
                UserOrRole::parse_from_openfga(user).map(TableAssignment::Modify)
            }
            APITableRelation::ManageTags => {
                UserOrRole::parse_from_openfga(user).map(TableAssignment::ManageTags)
            }
        }
    }

    fn openfga_user(&self) -> String {
        match self {
            TableAssignment::Ownership(user)
            | TableAssignment::PassGrants(user)
            | TableAssignment::ManageGrants(user)
            | TableAssignment::Describe(user)
            | TableAssignment::Select(user)
            | TableAssignment::Write(user)
            | TableAssignment::Modify(user)
            | TableAssignment::ManageTags(user) => user.to_openfga(),
        }
    }

    fn relation(&self) -> Self::Relation {
        match self {
            TableAssignment::Ownership(_) => APITableRelation::Ownership,
            TableAssignment::PassGrants { .. } => APITableRelation::PassGrants,
            TableAssignment::ManageGrants { .. } => APITableRelation::ManageGrants,
            TableAssignment::Describe { .. } => APITableRelation::Describe,
            TableAssignment::Select { .. } => APITableRelation::Select,
            TableAssignment::Write { .. } => APITableRelation::Write,
            TableAssignment::Modify { .. } => APITableRelation::Modify,
            TableAssignment::ManageTags { .. } => APITableRelation::ManageTags,
        }
    }
}

#[derive(Copy, Debug, Clone, Eq, PartialEq, Serialize, Deserialize, EnumIter)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=TableAction))]
#[serde(rename_all = "snake_case")]
pub(super) enum APITableAction {
    Drop,
    WriteData,
    ReadData,
    GetMetadata,
    Commit,
    Rename,
    /// May move this table into another namespace.
    Move,
    ReadAssignments,
    GrantPassGrants,
    GrantManageGrants,
    GrantManageTags,
    GrantDescribe,
    GrantSelect,
    GrantWrite,
    GrantModify,
    ChangeOwnership,
    GetTasks,
    ControlTasks,
    SetProtection,
}

#[derive(Copy, Debug, Clone, Eq, PartialEq, Serialize, Deserialize, EnumIter)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub(super) enum OpenFGATableAction {
    ReadAssignments,
    GrantPassGrants,
    GrantManageGrants,
    GrantManageTags,
    GrantDescribe,
    GrantSelect,
    GrantWrite,
    GrantModify,
    ChangeOwnership,
}

impl ReducedRelation for APITableRelation {
    type OpenFgaRelation = TableRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APITableRelation::Ownership => TableRelation::Ownership,
            APITableRelation::PassGrants => TableRelation::PassGrants,
            APITableRelation::ManageGrants => TableRelation::ManageGrants,
            APITableRelation::Describe => TableRelation::Describe,
            APITableRelation::Select => TableRelation::Select,
            APITableRelation::Write => TableRelation::Write,
            APITableRelation::Modify => TableRelation::Modify,
            APITableRelation::ManageTags => TableRelation::ManageTags,
        }
    }
}

impl ReducedRelation for APITableAction {
    type OpenFgaRelation = TableRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APITableAction::Drop => TableRelation::CanDrop,
            APITableAction::WriteData => TableRelation::CanWriteData,
            APITableAction::ReadData => TableRelation::CanReadData,
            APITableAction::GetMetadata => TableRelation::CanGetMetadata,
            APITableAction::Commit => TableRelation::CanCommit,
            APITableAction::Rename => TableRelation::CanRename,
            APITableAction::Move => TableRelation::CanMove,
            APITableAction::ReadAssignments => TableRelation::CanReadAssignments,
            APITableAction::GrantPassGrants => TableRelation::CanGrantPassGrants,
            APITableAction::GrantManageGrants => TableRelation::CanGrantManageGrants,
            APITableAction::GrantManageTags => TableRelation::CanGrantManageTags,
            APITableAction::GrantDescribe => TableRelation::CanGrantDescribe,
            APITableAction::GrantSelect => TableRelation::CanGrantSelect,
            APITableAction::GrantWrite => TableRelation::CanGrantWrite,
            APITableAction::GrantModify => TableRelation::CanGrantModify,
            APITableAction::ChangeOwnership => TableRelation::CanChangeOwnership,
            APITableAction::GetTasks => TableRelation::CanGetTasks,
            APITableAction::ControlTasks => TableRelation::CanControlTasks,
            APITableAction::SetProtection => TableRelation::CanSetProtection,
        }
    }
}

impl ReducedRelation for CatalogTableAction {
    type OpenFgaRelation = TableRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            CatalogTableAction::Drop { .. } => TableRelation::CanDrop,
            CatalogTableAction::WriteData => TableRelation::CanWriteData,
            CatalogTableAction::ReadData => TableRelation::CanReadData,
            CatalogTableAction::ManageTags => TableRelation::CanManageTags,
            CatalogTableAction::GetMetadata => TableRelation::CanGetMetadata,
            // Every commit is the write tier's, whatever it changes.
            CatalogTableAction::Commit { .. } => TableRelation::CanCommit,
            CatalogTableAction::Rename => TableRelation::CanRename,
            CatalogTableAction::Move { .. } => TableRelation::CanMove,
            CatalogTableAction::IncludeInList => TableRelation::CanIncludeInList,
            CatalogTableAction::Undrop => TableRelation::CanUndrop,
            CatalogTableAction::GetTasks => TableRelation::CanGetTasks,
            CatalogTableAction::ControlTasks => TableRelation::CanControlTasks,
            CatalogTableAction::SetProtection => TableRelation::CanSetProtection,
            // Same permission as `APITableAction::ReadAssignments`; see the
            // grant/assignment naming note at the top of this file.
            CatalogTableAction::ReadGrants => TableRelation::CanReadAssignments,
        }
    }
}

impl ReducedRelation for OpenFGATableAction {
    type OpenFgaRelation = TableRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            OpenFGATableAction::ReadAssignments => TableRelation::CanReadAssignments,
            OpenFGATableAction::GrantPassGrants => TableRelation::CanGrantPassGrants,
            OpenFGATableAction::GrantManageGrants => TableRelation::CanGrantManageGrants,
            OpenFGATableAction::GrantManageTags => TableRelation::CanGrantManageTags,
            OpenFGATableAction::GrantDescribe => TableRelation::CanGrantDescribe,
            OpenFGATableAction::GrantSelect => TableRelation::CanGrantSelect,
            OpenFGATableAction::GrantWrite => TableRelation::CanGrantWrite,
            OpenFGATableAction::GrantModify => TableRelation::CanGrantModify,
            OpenFGATableAction::ChangeOwnership => TableRelation::CanChangeOwnership,
        }
    }
}

#[derive(
    Debug,
    Copy,
    Clone,
    Hash,
    Eq,
    PartialEq,
    strum_macros::Display,
    EnumIter,
    strum_macros::VariantNames,
    strum_macros::EnumCount,
)]
#[strum(serialize_all = "snake_case")]
pub enum ViewRelation {
    // -- Hierarchical relations --
    Parent,
    // -- Direct relations --
    Ownership,
    PassGrants,
    ManageGrants,
    Describe,
    Select,
    /// The write tier.
    Write,
    Modify,
    ManageTags,
    // -- Actions --
    CanDrop,
    CanCommit,
    CanGetMetadata,
    CanSelect,
    CanRename,
    CanMove,
    CanIncludeInList,
    CanManageTags,
    CanReadAssignments,
    CanGrantPassGrants,
    CanGrantManageGrants,
    CanGrantDescribe,
    CanGrantSelect,
    CanGrantWrite,
    CanGrantModify,
    CanGrantManageTags,
    CanChangeOwnership,
    CanUndrop,
    CanGetTasks,
    CanControlTasks,
    CanSetProtection,
    CanChangeSecurityMode,
    // -- Revoke actions --
    CanRevokeDescribe,
    CanRevokeWrite,
    CanRevokeModify,
    CanRevokeSelect,
}

impl ReadsGrants for ViewRelation {
    fn reads_grants(&self) -> bool {
        matches!(self, Self::CanReadAssignments)
    }
}

impl ViewAction for ViewRelation {
    fn is_data_plane(&self) -> bool {
        matches!(self, Self::CanSelect)
    }
}
impl OpenFgaRelation for ViewRelation {}

impl From<CatalogViewAction> for ViewRelation {
    fn from(action: CatalogViewAction) -> Self {
        action.to_openfga()
    }
}

impl From<&CatalogViewAction> for ViewRelation {
    fn from(action: &CatalogViewAction) -> Self {
        action.to_openfga()
    }
}

#[derive(Debug, Clone, Deserialize, Copy, Eq, PartialEq, EnumIter, EnumString, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "open-api", schema(as=ViewRelation))]
pub(super) enum APIViewRelation {
    Ownership,
    PassGrants,
    ManageGrants,
    Describe,
    Select,
    Write,
    Modify,
    ManageTags,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum ViewAssignment {
    #[cfg_attr(feature = "open-api", schema(title = "ViewAssignmentOwnership"))]
    Ownership(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ViewAssignmentPassGrants"))]
    PassGrants(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ViewAssignmentManageGrants"))]
    ManageGrants(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ViewAssignmentDescribe"))]
    Describe(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ViewAssignmentSelect"))]
    Select(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ViewAssignmentWrite"))]
    Write(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ViewAssignmentModify"))]
    Modify(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "ViewAssignmentManageTags"))]
    ManageTags(UserOrRole),
}

impl GrantableRelation for APIViewRelation {
    fn grant_relation(&self) -> ViewRelation {
        match self {
            APIViewRelation::Ownership => ViewRelation::CanChangeOwnership,
            APIViewRelation::PassGrants => ViewRelation::CanGrantPassGrants,
            APIViewRelation::ManageGrants => ViewRelation::CanGrantManageGrants,
            APIViewRelation::Describe => ViewRelation::CanGrantDescribe,
            APIViewRelation::Select => ViewRelation::CanGrantSelect,
            APIViewRelation::Write => ViewRelation::CanGrantWrite,
            APIViewRelation::Modify => ViewRelation::CanGrantModify,
            APIViewRelation::ManageTags => ViewRelation::CanGrantManageTags,
        }
    }
}

impl Assignment for ViewAssignment {
    type Relation = APIViewRelation;

    fn try_from_user(
        user: &str,
        relation: &Self::Relation,
    ) -> Result<Self, ParseOpenFgaEntityError> {
        match relation {
            APIViewRelation::Ownership => {
                UserOrRole::parse_from_openfga(user).map(ViewAssignment::Ownership)
            }
            APIViewRelation::PassGrants => {
                UserOrRole::parse_from_openfga(user).map(ViewAssignment::PassGrants)
            }
            APIViewRelation::ManageGrants => {
                UserOrRole::parse_from_openfga(user).map(ViewAssignment::ManageGrants)
            }
            APIViewRelation::Describe => {
                UserOrRole::parse_from_openfga(user).map(ViewAssignment::Describe)
            }
            APIViewRelation::Select => {
                UserOrRole::parse_from_openfga(user).map(ViewAssignment::Select)
            }
            APIViewRelation::Write => {
                UserOrRole::parse_from_openfga(user).map(ViewAssignment::Write)
            }
            APIViewRelation::Modify => {
                UserOrRole::parse_from_openfga(user).map(ViewAssignment::Modify)
            }
            APIViewRelation::ManageTags => {
                UserOrRole::parse_from_openfga(user).map(ViewAssignment::ManageTags)
            }
        }
    }

    fn openfga_user(&self) -> String {
        match self {
            ViewAssignment::Ownership(user)
            | ViewAssignment::PassGrants(user)
            | ViewAssignment::ManageGrants(user)
            | ViewAssignment::Describe(user)
            | ViewAssignment::Select(user)
            | ViewAssignment::Write(user)
            | ViewAssignment::Modify(user)
            | ViewAssignment::ManageTags(user) => user.to_openfga(),
        }
    }

    fn relation(&self) -> Self::Relation {
        match self {
            ViewAssignment::Ownership(_) => APIViewRelation::Ownership,
            ViewAssignment::PassGrants { .. } => APIViewRelation::PassGrants,
            ViewAssignment::ManageGrants { .. } => APIViewRelation::ManageGrants,
            ViewAssignment::Describe { .. } => APIViewRelation::Describe,
            ViewAssignment::Select { .. } => APIViewRelation::Select,
            ViewAssignment::Write { .. } => APIViewRelation::Write,
            ViewAssignment::Modify { .. } => APIViewRelation::Modify,
            ViewAssignment::ManageTags { .. } => APIViewRelation::ManageTags,
        }
    }
}

#[derive(Copy, Debug, Clone, Eq, PartialEq, Serialize, Deserialize, EnumIter)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=ViewAction))]
#[serde(rename_all = "snake_case")]
pub(super) enum APIViewAction {
    Drop,
    Commit,
    GetMetadata,
    Select,
    Rename,
    /// May move this view into another namespace.
    Move,
    ReadAssignments,
    GrantPassGrants,
    GrantManageGrants,
    GrantManageTags,
    GrantDescribe,
    GrantSelect,
    GrantWrite,
    GrantModify,
    ChangeOwnership,
    GetTasks,
    ControlTasks,
    SetProtection,
}

#[derive(Copy, Debug, Clone, Eq, PartialEq, Serialize, Deserialize, EnumIter)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub(super) enum OpenFGAViewAction {
    ReadAssignments,
    GrantPassGrants,
    GrantManageGrants,
    GrantManageTags,
    GrantDescribe,
    GrantSelect,
    GrantWrite,
    GrantModify,
    ChangeOwnership,
}

impl ReducedRelation for APIViewRelation {
    type OpenFgaRelation = ViewRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APIViewRelation::Ownership => ViewRelation::Ownership,
            APIViewRelation::PassGrants => ViewRelation::PassGrants,
            APIViewRelation::ManageGrants => ViewRelation::ManageGrants,
            APIViewRelation::Describe => ViewRelation::Describe,
            APIViewRelation::Select => ViewRelation::Select,
            APIViewRelation::Write => ViewRelation::Write,
            APIViewRelation::Modify => ViewRelation::Modify,
            APIViewRelation::ManageTags => ViewRelation::ManageTags,
        }
    }
}

impl ReducedRelation for APIViewAction {
    type OpenFgaRelation = ViewRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APIViewAction::Drop => ViewRelation::CanDrop,
            APIViewAction::Commit => ViewRelation::CanCommit,
            APIViewAction::GetMetadata => ViewRelation::CanGetMetadata,
            APIViewAction::Select => ViewRelation::CanSelect,
            APIViewAction::Rename => ViewRelation::CanRename,
            APIViewAction::Move => ViewRelation::CanMove,
            APIViewAction::ReadAssignments => ViewRelation::CanReadAssignments,
            APIViewAction::GrantPassGrants => ViewRelation::CanGrantPassGrants,
            APIViewAction::GrantManageGrants => ViewRelation::CanGrantManageGrants,
            APIViewAction::GrantManageTags => ViewRelation::CanGrantManageTags,
            APIViewAction::GrantDescribe => ViewRelation::CanGrantDescribe,
            APIViewAction::GrantSelect => ViewRelation::CanGrantSelect,
            APIViewAction::GrantWrite => ViewRelation::CanGrantWrite,
            APIViewAction::GrantModify => ViewRelation::CanGrantModify,
            APIViewAction::ChangeOwnership => ViewRelation::CanChangeOwnership,
            APIViewAction::GetTasks => ViewRelation::CanGetTasks,
            APIViewAction::ControlTasks => ViewRelation::CanControlTasks,
            APIViewAction::SetProtection => ViewRelation::CanSetProtection,
        }
    }
}

impl ReducedRelation for CatalogViewAction {
    type OpenFgaRelation = ViewRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            CatalogViewAction::Drop { .. } => ViewRelation::CanDrop,
            CatalogViewAction::Commit { .. } => ViewRelation::CanCommit,
            CatalogViewAction::ManageTags => ViewRelation::CanManageTags,
            CatalogViewAction::GetMetadata => ViewRelation::CanGetMetadata,
            CatalogViewAction::Select => ViewRelation::CanSelect,
            CatalogViewAction::Rename => ViewRelation::CanRename,
            CatalogViewAction::Move { .. } => ViewRelation::CanMove,
            CatalogViewAction::IncludeInList => ViewRelation::CanIncludeInList,
            CatalogViewAction::Undrop => ViewRelation::CanUndrop,
            CatalogViewAction::GetTasks => ViewRelation::CanGetTasks,
            CatalogViewAction::ControlTasks => ViewRelation::CanControlTasks,
            CatalogViewAction::SetProtection => ViewRelation::CanSetProtection,
            // Same permission as `APIViewAction::ReadAssignments`; see the
            // grant/assignment naming note at the top of this file.
            CatalogViewAction::ReadGrants => ViewRelation::CanReadAssignments,
            CatalogViewAction::ChangeSecurityMode => ViewRelation::CanChangeSecurityMode,
        }
    }
}

impl ReducedRelation for OpenFGAViewAction {
    type OpenFgaRelation = ViewRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            OpenFGAViewAction::ReadAssignments => ViewRelation::CanReadAssignments,
            OpenFGAViewAction::GrantPassGrants => ViewRelation::CanGrantPassGrants,
            OpenFGAViewAction::GrantManageGrants => ViewRelation::CanGrantManageGrants,
            OpenFGAViewAction::GrantManageTags => ViewRelation::CanGrantManageTags,
            OpenFGAViewAction::GrantDescribe => ViewRelation::CanGrantDescribe,
            OpenFGAViewAction::GrantSelect => ViewRelation::CanGrantSelect,
            OpenFGAViewAction::GrantWrite => ViewRelation::CanGrantWrite,
            OpenFGAViewAction::GrantModify => ViewRelation::CanGrantModify,
            OpenFGAViewAction::ChangeOwnership => ViewRelation::CanChangeOwnership,
        }
    }
}

// =================== Generic Table Relations ===================

#[derive(
    Debug,
    Clone,
    Copy,
    Hash,
    Eq,
    PartialEq,
    strum_macros::Display,
    EnumIter,
    strum_macros::VariantNames,
    strum_macros::EnumCount,
)]
#[strum(serialize_all = "snake_case")]
pub enum GenericTableRelation {
    // -- Hierarchical relations --
    Parent,
    // -- Direct relations --
    Ownership,
    PassGrants,
    ManageGrants,
    Describe,
    Select,
    /// The write tier.
    Write,
    Modify,
    ManageTags,
    // -- Actions --
    CanDrop,
    CanUndrop,
    CanWriteData,
    CanReadData,
    CanGetMetadata,
    CanRename,
    CanMove,
    CanIncludeInList,
    CanGetTasks,
    CanControlTasks,
    CanSetProtection,
    CanManageTags,
    // -- Read assignments / grant actions --
    CanReadAssignments,
    CanGrantPassGrants,
    CanGrantManageGrants,
    CanGrantDescribe,
    CanGrantSelect,
    CanGrantWrite,
    CanGrantModify,
    CanGrantManageTags,
    CanChangeOwnership,
    // -- Revoke actions --
    CanRevokeDescribe,
    CanRevokeWrite,
    CanRevokeModify,
    CanRevokeSelect,
}

impl ReadsGrants for GenericTableRelation {
    fn reads_grants(&self) -> bool {
        matches!(self, Self::CanReadAssignments)
    }
}

impl GenericTableAction for GenericTableRelation {
    fn is_data_plane(&self) -> bool {
        matches!(self, Self::CanReadData | Self::CanWriteData)
    }
}
impl OpenFgaRelation for GenericTableRelation {}

impl From<CatalogGenericTableAction> for GenericTableRelation {
    fn from(action: CatalogGenericTableAction) -> Self {
        action.to_openfga()
    }
}

impl From<&CatalogGenericTableAction> for GenericTableRelation {
    fn from(action: &CatalogGenericTableAction) -> Self {
        action.to_openfga()
    }
}

impl ReducedRelation for CatalogGenericTableAction {
    type OpenFgaRelation = GenericTableRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            CatalogGenericTableAction::Drop { .. } => GenericTableRelation::CanDrop,
            CatalogGenericTableAction::Undrop => GenericTableRelation::CanUndrop,
            CatalogGenericTableAction::WriteData => GenericTableRelation::CanWriteData,
            CatalogGenericTableAction::ReadData => GenericTableRelation::CanReadData,
            CatalogGenericTableAction::ManageTags => GenericTableRelation::CanManageTags,
            CatalogGenericTableAction::GetMetadata => GenericTableRelation::CanGetMetadata,
            CatalogGenericTableAction::Rename => GenericTableRelation::CanRename,
            CatalogGenericTableAction::Move { .. } => GenericTableRelation::CanMove,
            CatalogGenericTableAction::IncludeInList => GenericTableRelation::CanIncludeInList,
            CatalogGenericTableAction::GetTasks => GenericTableRelation::CanGetTasks,
            CatalogGenericTableAction::ControlTasks => GenericTableRelation::CanControlTasks,
            CatalogGenericTableAction::SetProtection => GenericTableRelation::CanSetProtection,
            // Same permission as `APIGenericTableAction::ReadAssignments`; see the
            // grant/assignment naming note at the top of this file.
            CatalogGenericTableAction::ReadGrants => GenericTableRelation::CanReadAssignments,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Copy, Eq, PartialEq, EnumIter, EnumString, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "open-api", schema(as=GenericTableRelation))]
pub(super) enum APIGenericTableRelation {
    Ownership,
    PassGrants,
    ManageGrants,
    Describe,
    Select,
    Write,
    Modify,
    ManageTags,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum GenericTableAssignment {
    #[cfg_attr(
        feature = "open-api",
        schema(title = "GenericTableAssignmentOwnership")
    )]
    Ownership(UserOrRole),
    #[cfg_attr(
        feature = "open-api",
        schema(title = "GenericTableAssignmentPassGrants")
    )]
    PassGrants(UserOrRole),
    #[cfg_attr(
        feature = "open-api",
        schema(title = "GenericTableAssignmentManageGrants")
    )]
    ManageGrants(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "GenericTableAssignmentDescribe"))]
    Describe(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "GenericTableAssignmentSelect"))]
    Select(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "GenericTableAssignmentWrite"))]
    Write(UserOrRole),
    #[cfg_attr(feature = "open-api", schema(title = "GenericTableAssignmentModify"))]
    Modify(UserOrRole),
    #[cfg_attr(
        feature = "open-api",
        schema(title = "GenericTableAssignmentManageTags")
    )]
    ManageTags(UserOrRole),
}

impl GrantableRelation for APIGenericTableRelation {
    fn grant_relation(&self) -> GenericTableRelation {
        match self {
            APIGenericTableRelation::Ownership => GenericTableRelation::CanChangeOwnership,
            APIGenericTableRelation::PassGrants => GenericTableRelation::CanGrantPassGrants,
            APIGenericTableRelation::ManageGrants => GenericTableRelation::CanGrantManageGrants,
            APIGenericTableRelation::Describe => GenericTableRelation::CanGrantDescribe,
            APIGenericTableRelation::Select => GenericTableRelation::CanGrantSelect,
            APIGenericTableRelation::Write => GenericTableRelation::CanGrantWrite,
            APIGenericTableRelation::Modify => GenericTableRelation::CanGrantModify,
            APIGenericTableRelation::ManageTags => GenericTableRelation::CanGrantManageTags,
        }
    }
}

impl Assignment for GenericTableAssignment {
    type Relation = APIGenericTableRelation;

    fn try_from_user(
        user: &str,
        relation: &Self::Relation,
    ) -> Result<Self, ParseOpenFgaEntityError> {
        match relation {
            APIGenericTableRelation::Ownership => {
                UserOrRole::parse_from_openfga(user).map(GenericTableAssignment::Ownership)
            }
            APIGenericTableRelation::PassGrants => {
                UserOrRole::parse_from_openfga(user).map(GenericTableAssignment::PassGrants)
            }
            APIGenericTableRelation::ManageGrants => {
                UserOrRole::parse_from_openfga(user).map(GenericTableAssignment::ManageGrants)
            }
            APIGenericTableRelation::Describe => {
                UserOrRole::parse_from_openfga(user).map(GenericTableAssignment::Describe)
            }
            APIGenericTableRelation::Select => {
                UserOrRole::parse_from_openfga(user).map(GenericTableAssignment::Select)
            }
            APIGenericTableRelation::Write => {
                UserOrRole::parse_from_openfga(user).map(GenericTableAssignment::Write)
            }
            APIGenericTableRelation::Modify => {
                UserOrRole::parse_from_openfga(user).map(GenericTableAssignment::Modify)
            }
            APIGenericTableRelation::ManageTags => {
                UserOrRole::parse_from_openfga(user).map(GenericTableAssignment::ManageTags)
            }
        }
    }

    fn openfga_user(&self) -> String {
        match self {
            GenericTableAssignment::Ownership(user)
            | GenericTableAssignment::PassGrants(user)
            | GenericTableAssignment::ManageGrants(user)
            | GenericTableAssignment::Describe(user)
            | GenericTableAssignment::Select(user)
            | GenericTableAssignment::Write(user)
            | GenericTableAssignment::Modify(user)
            | GenericTableAssignment::ManageTags(user) => user.to_openfga(),
        }
    }

    fn relation(&self) -> Self::Relation {
        match self {
            GenericTableAssignment::Ownership(_) => APIGenericTableRelation::Ownership,
            GenericTableAssignment::PassGrants(_) => APIGenericTableRelation::PassGrants,
            GenericTableAssignment::ManageGrants(_) => APIGenericTableRelation::ManageGrants,
            GenericTableAssignment::Describe(_) => APIGenericTableRelation::Describe,
            GenericTableAssignment::Select(_) => APIGenericTableRelation::Select,
            GenericTableAssignment::Write(_) => APIGenericTableRelation::Write,
            GenericTableAssignment::Modify(_) => APIGenericTableRelation::Modify,
            GenericTableAssignment::ManageTags(_) => APIGenericTableRelation::ManageTags,
        }
    }
}

#[derive(Copy, Debug, Clone, Eq, PartialEq, Serialize, Deserialize, EnumIter)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub(super) enum OpenFGAGenericTableAction {
    ReadAssignments,
    GrantPassGrants,
    GrantManageGrants,
    GrantManageTags,
    GrantDescribe,
    GrantSelect,
    GrantWrite,
    GrantModify,
    ChangeOwnership,
}

impl ReducedRelation for APIGenericTableRelation {
    type OpenFgaRelation = GenericTableRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APIGenericTableRelation::Ownership => GenericTableRelation::Ownership,
            APIGenericTableRelation::PassGrants => GenericTableRelation::PassGrants,
            APIGenericTableRelation::ManageGrants => GenericTableRelation::ManageGrants,
            APIGenericTableRelation::Describe => GenericTableRelation::Describe,
            APIGenericTableRelation::Select => GenericTableRelation::Select,
            APIGenericTableRelation::Write => GenericTableRelation::Write,
            APIGenericTableRelation::Modify => GenericTableRelation::Modify,
            APIGenericTableRelation::ManageTags => GenericTableRelation::ManageTags,
        }
    }
}

impl ReducedRelation for OpenFGAGenericTableAction {
    type OpenFgaRelation = GenericTableRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            OpenFGAGenericTableAction::ReadAssignments => GenericTableRelation::CanReadAssignments,
            OpenFGAGenericTableAction::GrantPassGrants => GenericTableRelation::CanGrantPassGrants,
            OpenFGAGenericTableAction::GrantManageGrants => {
                GenericTableRelation::CanGrantManageGrants
            }
            OpenFGAGenericTableAction::GrantManageTags => GenericTableRelation::CanGrantManageTags,
            OpenFGAGenericTableAction::GrantDescribe => GenericTableRelation::CanGrantDescribe,
            OpenFGAGenericTableAction::GrantSelect => GenericTableRelation::CanGrantSelect,
            OpenFGAGenericTableAction::GrantWrite => GenericTableRelation::CanGrantWrite,
            OpenFGAGenericTableAction::GrantModify => GenericTableRelation::CanGrantModify,
            OpenFGAGenericTableAction::ChangeOwnership => GenericTableRelation::CanChangeOwnership,
        }
    }
}

// Mirrors `APITableAction` minus `Commit`, which the generic-table
// authorization model does not expose.
#[derive(Copy, Debug, Clone, Eq, PartialEq, Serialize, Deserialize, EnumIter)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=GenericTableAction))]
#[serde(rename_all = "snake_case")]
pub(super) enum APIGenericTableAction {
    Drop,
    Undrop,
    WriteData,
    ReadData,
    GetMetadata,
    Rename,
    /// May move this generic table into another namespace.
    Move,
    IncludeInList,
    GetTasks,
    ControlTasks,
    SetProtection,
    ReadAssignments,
    GrantPassGrants,
    GrantManageGrants,
    GrantManageTags,
    GrantDescribe,
    GrantSelect,
    GrantWrite,
    GrantModify,
    ChangeOwnership,
}

impl ReducedRelation for APIGenericTableAction {
    type OpenFgaRelation = GenericTableRelation;

    fn to_openfga(&self) -> Self::OpenFgaRelation {
        match self {
            APIGenericTableAction::Drop => GenericTableRelation::CanDrop,
            APIGenericTableAction::Undrop => GenericTableRelation::CanUndrop,
            APIGenericTableAction::WriteData => GenericTableRelation::CanWriteData,
            APIGenericTableAction::ReadData => GenericTableRelation::CanReadData,
            APIGenericTableAction::GetMetadata => GenericTableRelation::CanGetMetadata,
            APIGenericTableAction::Rename => GenericTableRelation::CanRename,
            APIGenericTableAction::Move => GenericTableRelation::CanMove,
            APIGenericTableAction::IncludeInList => GenericTableRelation::CanIncludeInList,
            APIGenericTableAction::GetTasks => GenericTableRelation::CanGetTasks,
            APIGenericTableAction::ControlTasks => GenericTableRelation::CanControlTasks,
            APIGenericTableAction::SetProtection => GenericTableRelation::CanSetProtection,
            APIGenericTableAction::ReadAssignments => GenericTableRelation::CanReadAssignments,
            APIGenericTableAction::GrantPassGrants => GenericTableRelation::CanGrantPassGrants,
            APIGenericTableAction::GrantManageGrants => GenericTableRelation::CanGrantManageGrants,
            APIGenericTableAction::GrantManageTags => GenericTableRelation::CanGrantManageTags,
            APIGenericTableAction::GrantDescribe => GenericTableRelation::CanGrantDescribe,
            APIGenericTableAction::GrantSelect => GenericTableRelation::CanGrantSelect,
            APIGenericTableAction::GrantWrite => GenericTableRelation::CanGrantWrite,
            APIGenericTableAction::GrantModify => GenericTableRelation::CanGrantModify,
            APIGenericTableAction::ChangeOwnership => GenericTableRelation::CanChangeOwnership,
        }
    }
}

impl RevocableRelation for APIWarehouseRelation {
    fn revoke_relation(&self) -> WarehouseRelation {
        match self {
            // Delegable, so taking them back is administration.
            APIWarehouseRelation::Create => WarehouseRelation::CanRevokeCreate,
            APIWarehouseRelation::Describe => WarehouseRelation::CanRevokeDescribe,
            APIWarehouseRelation::Write => WarehouseRelation::CanRevokeWrite,
            APIWarehouseRelation::Modify => WarehouseRelation::CanRevokeModify,
            APIWarehouseRelation::Select => WarehouseRelation::CanRevokeSelect,
            // Never delegable, so one relation covers both directions.
            APIWarehouseRelation::Ownership
            | APIWarehouseRelation::PassGrants
            | APIWarehouseRelation::ManageGrants
            | APIWarehouseRelation::ManageTags => self.grant_relation(),
        }
    }
}

impl RevocableRelation for APINamespaceRelation {
    fn revoke_relation(&self) -> NamespaceRelation {
        match self {
            // Delegable, so taking them back is administration.
            APINamespaceRelation::Create => NamespaceRelation::CanRevokeCreate,
            APINamespaceRelation::Describe => NamespaceRelation::CanRevokeDescribe,
            APINamespaceRelation::Write => NamespaceRelation::CanRevokeWrite,
            APINamespaceRelation::Modify => NamespaceRelation::CanRevokeModify,
            APINamespaceRelation::Select => NamespaceRelation::CanRevokeSelect,
            // Never delegable, so one relation covers both directions.
            APINamespaceRelation::Ownership
            | APINamespaceRelation::PassGrants
            | APINamespaceRelation::ManageGrants
            | APINamespaceRelation::ManageTags => self.grant_relation(),
        }
    }
}

impl RevocableRelation for APITableRelation {
    fn revoke_relation(&self) -> TableRelation {
        match self {
            // Delegable, so taking them back is administration.
            APITableRelation::Describe => TableRelation::CanRevokeDescribe,
            APITableRelation::Write => TableRelation::CanRevokeWrite,
            APITableRelation::Modify => TableRelation::CanRevokeModify,
            APITableRelation::Select => TableRelation::CanRevokeSelect,
            // Never delegable, so one relation covers both directions.
            APITableRelation::Ownership
            | APITableRelation::PassGrants
            | APITableRelation::ManageGrants
            | APITableRelation::ManageTags => self.grant_relation(),
        }
    }
}

impl RevocableRelation for APIViewRelation {
    fn revoke_relation(&self) -> ViewRelation {
        match self {
            // Delegable, so taking them back is administration.
            APIViewRelation::Describe => ViewRelation::CanRevokeDescribe,
            APIViewRelation::Write => ViewRelation::CanRevokeWrite,
            APIViewRelation::Modify => ViewRelation::CanRevokeModify,
            APIViewRelation::Select => ViewRelation::CanRevokeSelect,
            // Never delegable, so one relation covers both directions.
            APIViewRelation::Ownership
            | APIViewRelation::PassGrants
            | APIViewRelation::ManageGrants
            | APIViewRelation::ManageTags => self.grant_relation(),
        }
    }
}

impl RevocableRelation for APIGenericTableRelation {
    fn revoke_relation(&self) -> GenericTableRelation {
        match self {
            // Delegable, so taking them back is administration.
            APIGenericTableRelation::Describe => GenericTableRelation::CanRevokeDescribe,
            APIGenericTableRelation::Write => GenericTableRelation::CanRevokeWrite,
            APIGenericTableRelation::Modify => GenericTableRelation::CanRevokeModify,
            APIGenericTableRelation::Select => GenericTableRelation::CanRevokeSelect,
            // Never delegable, so one relation covers both directions.
            APIGenericTableRelation::Ownership
            | APIGenericTableRelation::PassGrants
            | APIGenericTableRelation::ManageGrants
            | APIGenericTableRelation::ManageTags => self.grant_relation(),
        }
    }
}

impl RevocableRelation for APIRoleRelation {
    /// Revoking shares the grant relation: role membership is not delegable.
    fn revoke_relation(&self) -> RoleRelation {
        self.grant_relation()
    }
}

impl RevocableRelation for APIServerRelation {
    /// Revoking shares the grant relation: no privilege at server level is delegable.
    fn revoke_relation(&self) -> ServerRelation {
        self.grant_relation()
    }
}

impl RevocableRelation for APIProjectRelation {
    /// Revoking shares the grant relation: project privileges are granted by `security_admin`, never delegated.
    fn revoke_relation(&self) -> ProjectRelation {
        self.grant_relation()
    }
}

impl RevocableRelation for APITagRelation {
    /// Revoking shares the grant relation: applying a tag is granted by its owner, never delegated.
    fn revoke_relation(&self) -> TagRelation {
        self.grant_relation()
    }
}

#[cfg(test)]
pub(crate) mod test {
    use super::*;

    #[test]
    fn test_assignment_serialization() {
        let user_id = UserId::new_unchecked("oidc", "my_user");
        let user_or_role = UserOrRole::User(user_id);
        let assignment = ServerAssignment::Admin(user_or_role);
        let serialized = serde_json::to_string(&assignment).unwrap();
        let expected = serde_json::json!({
            "type": "admin",
            "user": "oidc~my_user"
        });
        assert_eq!(
            expected,
            serde_json::from_str::<serde_json::Value>(&serialized).unwrap()
        );
    }

    #[test]
    fn user_or_role_serde() {
        let user_id = UserId::new_unchecked("oidc", "my_user");
        let user_or_role = UserOrRole::User(user_id);
        let serialized = serde_json::to_string(&user_or_role).unwrap();
        let expected = serde_json::json!({"user": "oidc~my_user"});
        assert_eq!(
            expected,
            serde_json::from_str::<serde_json::Value>(&serialized).unwrap()
        );
    }

    // `manage_tags` must map to its OWN grant/stored relations at every object
    // level — never to `manage_grants`'. The compiler cannot catch such a
    // copy-paste (both sides are the same relation enum), so pin it here.
    #[test]
    fn manage_tags_maps_to_its_own_grant_and_stored_relations() {
        assert_eq!(
            APIWarehouseRelation::ManageTags.grant_relation(),
            WarehouseRelation::CanGrantManageTags
        );
        assert_eq!(
            APIWarehouseRelation::ManageTags.to_openfga(),
            WarehouseRelation::ManageTags
        );
        assert_eq!(
            APINamespaceRelation::ManageTags.grant_relation(),
            NamespaceRelation::CanGrantManageTags
        );
        assert_eq!(
            APINamespaceRelation::ManageTags.to_openfga(),
            NamespaceRelation::ManageTags
        );
        assert_eq!(
            APITableRelation::ManageTags.grant_relation(),
            TableRelation::CanGrantManageTags
        );
        assert_eq!(
            APITableRelation::ManageTags.to_openfga(),
            TableRelation::ManageTags
        );
        assert_eq!(
            APIViewRelation::ManageTags.grant_relation(),
            ViewRelation::CanGrantManageTags
        );
        assert_eq!(
            APIViewRelation::ManageTags.to_openfga(),
            ViewRelation::ManageTags
        );
        assert_eq!(
            APIGenericTableRelation::ManageTags.grant_relation(),
            GenericTableRelation::CanGrantManageTags
        );
        assert_eq!(
            APIGenericTableRelation::ManageTags.to_openfga(),
            GenericTableRelation::ManageTags
        );
    }

    /// Every commit asks `can_commit`: data-only commits, structural ones, requests without
    /// updates, commits to a staged table and checks that name no update kinds.
    #[test]
    fn every_commit_maps_to_can_commit() {
        use std::sync::Arc;

        use lakekeeper::service::authz::{CommitFacts, TableUpdateKind};

        let commit = |kinds: &[TableUpdateKind], commit_facts| {
            CatalogTableAction::Commit {
                updated_properties: Arc::default(),
                removed_properties: Arc::default(),
                target_refs: Arc::default(),
                update_kinds: Arc::new(kinds.iter().copied().collect()),
                commit_facts,
            }
            .to_openfga()
        };
        let append = [
            TableUpdateKind::AddSnapshot,
            TableUpdateKind::SetSnapshotRef,
        ];
        let facts = [
            CommitFacts::live_check_for_tests(),
            CommitFacts::live_request_for_tests(),
            CommitFacts::staged_request_for_tests(),
            CommitFacts::default(),
        ];
        for commit_facts in facts {
            for kinds in [
                &append[..],
                &[],
                &[TableUpdateKind::AddSchema],
                &[
                    TableUpdateKind::RemoveSnapshots,
                    TableUpdateKind::RemoveSnapshotRef,
                ],
            ] {
                assert_eq!(
                    commit(kinds, commit_facts),
                    TableRelation::CanCommit,
                    "{kinds:?} with {commit_facts:?}"
                );
            }
        }
        let with_properties = CatalogTableAction::Commit {
            updated_properties: Arc::new(
                [("owner".to_string(), "team".to_string())]
                    .into_iter()
                    .collect(),
            ),
            removed_properties: Arc::default(),
            target_refs: Arc::default(),
            update_kinds: Arc::new([TableUpdateKind::SetProperties].into_iter().collect()),
            commit_facts: CommitFacts::live_request_for_tests(),
        };
        assert_eq!(with_properties.to_openfga(), TableRelation::CanCommit);
    }

    // Both relations resolve alike in the model, so a swap would pass every model test.
    #[test]
    fn storage_and_credential_updates_map_to_their_own_relations() {
        assert_eq!(
            CatalogWarehouseAction::UpdateStorage.to_openfga(),
            WarehouseRelation::CanUpdateStorage
        );
        assert_eq!(
            CatalogWarehouseAction::UpdateStorageCredential.to_openfga(),
            WarehouseRelation::CanUpdateStorageCredential
        );
    }

    // A view's commit and security mode switch can resolve alike in the model, so a swap would
    // pass every model test.
    #[test]
    fn view_security_mode_change_maps_to_its_own_relation() {
        assert_eq!(
            CatalogViewAction::ChangeSecurityMode.to_openfga(),
            ViewRelation::CanChangeSecurityMode
        );
    }

    #[test]
    fn tag_creator_maps_to_its_own_grant_and_stored_relations() {
        assert_eq!(
            APIProjectRelation::TagCreator.grant_relation(),
            ProjectRelation::CanGrantTagCreator
        );
        assert_eq!(
            APIProjectRelation::TagCreator.to_openfga(),
            ProjectRelation::TagCreator
        );
    }

    #[test]
    fn manage_tags_and_tag_creator_assignments_round_trip_to_their_relations() {
        let u = || UserOrRole::User(UserId::new_unchecked("oidc", "u"));
        assert_eq!(
            WarehouseAssignment::ManageTags(u()).relation(),
            APIWarehouseRelation::ManageTags
        );
        assert_eq!(
            NamespaceAssignment::ManageTags(u()).relation(),
            APINamespaceRelation::ManageTags
        );
        assert_eq!(
            TableAssignment::ManageTags(u()).relation(),
            APITableRelation::ManageTags
        );
        assert_eq!(
            ViewAssignment::ManageTags(u()).relation(),
            APIViewRelation::ManageTags
        );
        assert_eq!(
            GenericTableAssignment::ManageTags(u()).relation(),
            APIGenericTableRelation::ManageTags
        );
        assert_eq!(
            ProjectAssignment::TagCreator(u()).relation(),
            APIProjectRelation::TagCreator
        );
    }

    /// The assignments API names the write tier `write`, in the relation filter and in the
    /// `type` of an assignment, and stores it as `write`.
    #[test]
    fn the_assignments_api_names_the_write_tier_write() {
        let u = || UserOrRole::User(UserId::new_unchecked("oidc", "u"));
        let type_of = |assignment: serde_json::Value| assignment["type"].clone();
        assert_eq!(
            type_of(serde_json::to_value(ProjectAssignment::Write(u())).unwrap()),
            "write"
        );
        assert_eq!(
            type_of(serde_json::to_value(WarehouseAssignment::Write(u())).unwrap()),
            "write"
        );
        assert_eq!(
            type_of(serde_json::to_value(NamespaceAssignment::Write(u())).unwrap()),
            "write"
        );
        assert_eq!(
            type_of(serde_json::to_value(TableAssignment::Write(u())).unwrap()),
            "write"
        );
        assert_eq!(
            type_of(serde_json::to_value(ViewAssignment::Write(u())).unwrap()),
            "write"
        );
        assert_eq!(
            type_of(serde_json::to_value(GenericTableAssignment::Write(u())).unwrap()),
            "write"
        );
        let filter = serde_json::json!("write");
        assert_eq!(
            serde_json::from_value::<APIProjectRelation>(filter.clone())
                .unwrap()
                .to_openfga(),
            ProjectRelation::Write
        );
        assert_eq!(
            serde_json::from_value::<APIWarehouseRelation>(filter.clone())
                .unwrap()
                .to_openfga(),
            WarehouseRelation::Write
        );
        assert_eq!(
            serde_json::from_value::<APINamespaceRelation>(filter.clone())
                .unwrap()
                .to_openfga(),
            NamespaceRelation::Write
        );
        assert_eq!(
            serde_json::from_value::<APITableRelation>(filter.clone())
                .unwrap()
                .to_openfga(),
            TableRelation::Write
        );
        assert_eq!(
            serde_json::from_value::<APIGenericTableRelation>(filter.clone())
                .unwrap()
                .to_openfga(),
            GenericTableRelation::Write
        );
        assert_eq!(
            serde_json::from_value::<APIViewRelation>(filter)
                .unwrap()
                .to_openfga(),
            ViewRelation::Write
        );
        assert_eq!(TableRelation::Write.to_string(), "write");
        assert_eq!(
            serde_json::to_value(APITableAction::GrantWrite).unwrap(),
            "grant_write"
        );
        // `modify` keeps its name in both APIs.
        assert_eq!(
            type_of(serde_json::to_value(TableAssignment::Modify(u())).unwrap()),
            "modify"
        );
        assert_eq!(TableRelation::Modify.to_string(), "modify");
    }
}
