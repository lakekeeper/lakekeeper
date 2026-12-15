use std::{collections::HashSet, sync::Arc};

use iceberg_ext::catalog::rest::ErrorModel;
use limes::Subject;
use serde_json::Value;
use uuid::Uuid;

use crate::{
    api::{
        ApiContext, ArcRequestMetadata,
        management::v1::user::{UserLastUpdatedWith, UserType},
        scim::{
            error::{ScimError, ScimResult},
            filter::{parse_group_filter, parse_user_filter},
            patch::{ParsedPatchOperation, PatchOpKind, PatchPath},
            types::{
                ScimEmail, ScimGroupMemberRequest, ScimGroupRequest, ScimListQuery, ScimPagination,
                ScimUserRequest,
            },
        },
    },
    config::{ScimRuntimeConfig, ScimSubjectAttribute},
    service::{
        ArcProjectId, ArcRoleIdent, AssignedUser, CatalogBackendError, CatalogRoleAssignmentOps,
        CatalogRoleForAssignment, CatalogRoleOps, CatalogScimOps, CatalogStore, CatalogUserOps,
        CatalogUserRoleAssignmentUser, DeletedUser, GetRoleByIdentError, ListRoleMembersResult,
        NewScimGroup, RoleIdent, RoleProviderId, RoleSourceId, ScimGroup, ScimStoreError, ScimUser,
        ScimUserUpdate, SecretStore, State, UserUpsertMode, WriteTransaction,
        authn::{ArcUserId, UserId as ServiceUserId},
        authz::{Authorizer, GrantSpec},
        events::{
            DeleteRoleEvent, EventDispatcher, GrantsChangedEvent, RoleMembersSyncedEvent,
            UserDeletedEvent,
        },
    },
};

pub(crate) fn map_catalog_error(error: &CatalogBackendError) -> ScimError {
    tracing::error!(error = %error, "SCIM catalog operation failed");
    ScimError::internal("The provisioning operation failed.")
}

pub(crate) fn map_store_error(error: ScimStoreError) -> ScimError {
    match error {
        ScimStoreError::Conflict { field, .. } => {
            ScimError::conflict_unique(format!("A SCIM resource with this {field} already exists."))
        }
        ScimStoreError::Backend(error) => map_catalog_error(&error),
    }
}

fn map_error_model(error: ErrorModel) -> ScimError {
    if error.code >= 500 {
        tracing::error!(error = %error, "SCIM operation failed");
        ScimError::internal("The provisioning operation failed.")
    } else {
        ScimError::invalid_value(error.message)
    }
}

fn map_api_error(error: iceberg_ext::catalog::rest::IcebergErrorResponse) -> ScimError {
    map_error_model(error.error)
}

pub(crate) fn derive_user_id(
    config: &ScimRuntimeConfig,
    request: &ScimUserRequest,
) -> ScimResult<ServiceUserId> {
    let subject = match config.subject_attribute {
        ScimSubjectAttribute::ExternalId => request
            .external_id
            .as_deref()
            .filter(|value| !value.is_empty()),
        ScimSubjectAttribute::UserName => request
            .user_name
            .as_deref()
            .filter(|value| !value.is_empty()),
    }
    .ok_or_else(|| {
        let field = match config.subject_attribute {
            ScimSubjectAttribute::ExternalId => "externalId",
            ScimSubjectAttribute::UserName => "userName",
        };
        ScimError::invalid_value(format!(
            "A non-empty {field} is required to identify the user."
        ))
    })?;
    ServiceUserId::try_new(Subject::new(
        Some(config.idp_id.clone()),
        subject.to_string(),
    ))
    .map_err(map_error_model)
}

struct UserFields {
    user_name: String,
    external_id: Option<String>,
    display_name: String,
    given_name: Option<String>,
    family_name: Option<String>,
    email: Option<String>,
    active: bool,
}

impl UserFields {
    fn from_existing(user: &ScimUser) -> Self {
        Self {
            user_name: user.user_name.clone(),
            external_id: user.external_id.clone(),
            display_name: user.display_name.clone(),
            given_name: user.given_name.clone(),
            family_name: user.family_name.clone(),
            email: user.email.clone(),
            active: user.active,
        }
    }

    fn from_request(config: &ScimRuntimeConfig, request: &ScimUserRequest) -> ScimResult<Self> {
        let user_name = request
            .user_name
            .clone()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                ScimError::invalid_value("userName is required and must not be empty.")
            })?;
        let external_id = request
            .external_id
            .clone()
            .filter(|value| !value.is_empty());
        if matches!(config.subject_attribute, ScimSubjectAttribute::ExternalId)
            && external_id.is_none()
        {
            return Err(ScimError::invalid_value(
                "externalId is required and must not be empty.",
            ));
        }
        let display_name = request
            .display_name()
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| user_name.clone());
        Ok(Self {
            user_name,
            external_id,
            display_name,
            given_name: request
                .name
                .as_ref()
                .and_then(|name| name.given_name.clone()),
            family_name: request
                .name
                .as_ref()
                .and_then(|name| name.family_name.clone()),
            email: request.primary_email(),
            active: request.active.unwrap_or(true),
        })
    }

    fn subject(&self, config: &ScimRuntimeConfig) -> Option<&str> {
        match config.subject_attribute {
            ScimSubjectAttribute::ExternalId => self.external_id.as_deref(),
            ScimSubjectAttribute::UserName => Some(self.user_name.as_str()),
        }
        .filter(|value| !value.is_empty())
    }

    fn validate_subject(
        &self,
        config: &ScimRuntimeConfig,
        user_id: &ServiceUserId,
    ) -> ScimResult<()> {
        let Some(subject) = self.subject(config) else {
            return Err(ScimError::mutability(
                "The configured subject attribute must not change for an existing user.",
            ));
        };
        if subject != user_id.subject_in_idp() {
            return Err(ScimError::mutability(
                "The configured subject attribute must not change for an existing user.",
            ));
        }
        Ok(())
    }
}

fn parse_string_value(value: Option<&Value>, field: &str) -> ScimResult<String> {
    match value {
        Some(Value::String(value)) => Ok(value.clone()),
        _ => Err(ScimError::invalid_value(format!(
            "PATCH value for {field} must be a string."
        ))),
    }
}

fn parse_optional_string_value(value: Option<&Value>, field: &str) -> ScimResult<Option<String>> {
    match value {
        Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if value.is_empty() => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        _ => Err(ScimError::invalid_value(format!(
            "PATCH value for {field} must be a string or null."
        ))),
    }
}

fn parse_bool_value(value: Option<&Value>) -> ScimResult<bool> {
    match value {
        Some(Value::Bool(value)) => Ok(*value),
        Some(Value::String(value)) if value.eq_ignore_ascii_case("true") => Ok(true),
        Some(Value::String(value)) if value.eq_ignore_ascii_case("false") => Ok(false),
        _ => Err(ScimError::invalid_value(
            "PATCH value for active must be a boolean.",
        )),
    }
}

fn apply_emails_value(fields: &mut UserFields, value: Option<&Value>) -> ScimResult<()> {
    match value {
        Some(Value::Null) => {
            fields.email = None;
            Ok(())
        }
        Some(Value::Array(_)) => {
            let emails: Vec<ScimEmail> =
                serde_json::from_value(value.cloned().unwrap_or(Value::Null)).map_err(|_| {
                    ScimError::invalid_value("emails must be an array of email objects.")
                })?;
            fields.email = emails
                .iter()
                .find(|email| email.primary)
                .or_else(|| emails.first())
                .map(|email| email.value.clone())
                .filter(|value| !value.is_empty());
            Ok(())
        }
        _ => Err(ScimError::invalid_value(
            "emails must be an array of email objects.",
        )),
    }
}

fn apply_name_value(fields: &mut UserFields, value: Option<&Value>) -> ScimResult<()> {
    match value {
        Some(Value::Null) => {
            fields.given_name = None;
            fields.family_name = None;
            Ok(())
        }
        Some(Value::Object(map)) => {
            if let Some(formatted) = map.get("formatted") {
                match formatted {
                    Value::Null => {}
                    Value::String(value) if value.is_empty() => {}
                    Value::String(value) => fields.display_name.clone_from(value),
                    _ => {
                        return Err(ScimError::invalid_value("name.formatted must be a string."));
                    }
                }
            }
            if let Some(given) = map.get("givenName") {
                fields.given_name = match given {
                    Value::Null => None,
                    Value::String(value) if value.is_empty() => None,
                    Value::String(value) => Some(value.clone()),
                    _ => {
                        return Err(ScimError::invalid_value("name.givenName must be a string."));
                    }
                };
            }
            if let Some(family) = map.get("familyName") {
                fields.family_name = match family {
                    Value::Null => None,
                    Value::String(value) if value.is_empty() => None,
                    Value::String(value) => Some(value.clone()),
                    _ => {
                        return Err(ScimError::invalid_value(
                            "name.familyName must be a string.",
                        ));
                    }
                };
            }
            Ok(())
        }
        _ => Err(ScimError::invalid_value("name must be an object or null.")),
    }
}

fn apply_user_object(
    fields: &mut UserFields,
    value: Option<&Value>,
    config: &ScimRuntimeConfig,
) -> ScimResult<()> {
    let Some(Value::Object(map)) = value else {
        return Err(ScimError::invalid_value(
            "PATCH root value must be an object.",
        ));
    };
    for (key, value) in map {
        match key.as_str() {
            "userName" => {
                let user_name = match value {
                    Value::String(value) if !value.is_empty() => value.clone(),
                    _ if matches!(config.subject_attribute, ScimSubjectAttribute::UserName) => {
                        return Err(ScimError::mutability(
                            "The configured subject attribute must not change for an existing user.",
                        ));
                    }
                    _ => {
                        return Err(ScimError::invalid_value(
                            "userName must be a non-empty string.",
                        ));
                    }
                };
                fields.user_name = user_name;
            }
            "externalId" => {
                fields.external_id = match value {
                    Value::Null => None,
                    Value::String(value) if value.is_empty() => None,
                    Value::String(value) => Some(value.clone()),
                    _ => {
                        return Err(ScimError::invalid_value(
                            "externalId must be a string or null.",
                        ));
                    }
                };
            }
            "displayName" => {
                fields.display_name = match value {
                    Value::Null => fields.user_name.clone(),
                    Value::String(value) if !value.is_empty() => value.clone(),
                    _ => {
                        return Err(ScimError::invalid_value(
                            "displayName must be a non-empty string.",
                        ));
                    }
                };
            }
            "name" => apply_name_value(fields, Some(value))?,
            "emails" => apply_emails_value(fields, Some(value))?,
            "active" => fields.active = parse_bool_value(Some(value))?,
            _ => {}
        }
    }
    Ok(())
}

fn apply_user_patch(
    config: &ScimRuntimeConfig,
    existing: &ScimUser,
    operations: &[ParsedPatchOperation],
) -> ScimResult<UserFields> {
    let mut fields = UserFields::from_existing(existing);
    for operation in operations {
        match operation.op {
            PatchOpKind::Remove => match &operation.path {
                PatchPath::Root => {
                    return Err(ScimError::invalid_path(
                        "The root PATCH path cannot be removed.",
                    ));
                }
                PatchPath::ExternalId => fields.external_id = None,
                PatchPath::Name => {
                    fields.given_name = None;
                    fields.family_name = None;
                }
                PatchPath::NameFormatted => {}
                PatchPath::NameGivenName => fields.given_name = None,
                PatchPath::NameFamilyName => fields.family_name = None,
                PatchPath::Emails | PatchPath::EmailValue { .. } => fields.email = None,
                PatchPath::UserName
                    if matches!(config.subject_attribute, ScimSubjectAttribute::UserName) =>
                {
                    return Err(ScimError::mutability(
                        "The configured subject attribute must not change for an existing user.",
                    ));
                }
                PatchPath::Active | PatchPath::UserName | PatchPath::DisplayName => {
                    return Err(ScimError::invalid_value(
                        "Required user attributes cannot be removed.",
                    ));
                }
                PatchPath::Members | PatchPath::MembersByValue(_) => {
                    return Err(ScimError::invalid_path("members is not a user attribute."));
                }
            },
            PatchOpKind::Add | PatchOpKind::Replace => match &operation.path {
                PatchPath::Root => {
                    apply_user_object(&mut fields, operation.value.as_ref(), config)?;
                }
                PatchPath::Active => {
                    fields.active = parse_bool_value(operation.value.as_ref())?;
                }
                PatchPath::UserName => {
                    let value = parse_string_value(operation.value.as_ref(), "userName")?;
                    if value.is_empty() {
                        if matches!(config.subject_attribute, ScimSubjectAttribute::UserName) {
                            return Err(ScimError::mutability(
                                "The configured subject attribute must not change for an existing user.",
                            ));
                        }
                        return Err(ScimError::invalid_value("userName must not be empty."));
                    }
                    fields.user_name = value;
                }
                PatchPath::ExternalId => {
                    fields.external_id =
                        parse_optional_string_value(operation.value.as_ref(), "externalId")?;
                }
                PatchPath::DisplayName => {
                    let value = parse_string_value(operation.value.as_ref(), "displayName")?;
                    if value.is_empty() {
                        return Err(ScimError::invalid_value("displayName must not be empty."));
                    }
                    fields.display_name = value;
                }
                PatchPath::Name => apply_name_value(&mut fields, operation.value.as_ref())?,
                PatchPath::NameFormatted => {
                    let value = parse_string_value(operation.value.as_ref(), "name.formatted")?;
                    if !value.is_empty() {
                        fields.display_name = value;
                    }
                }
                PatchPath::NameGivenName => {
                    fields.given_name =
                        parse_optional_string_value(operation.value.as_ref(), "name.givenName")?;
                }
                PatchPath::NameFamilyName => {
                    fields.family_name =
                        parse_optional_string_value(operation.value.as_ref(), "name.familyName")?;
                }
                PatchPath::Emails => apply_emails_value(&mut fields, operation.value.as_ref())?,
                PatchPath::EmailValue { .. } => {
                    fields.email = Some(parse_string_value(operation.value.as_ref(), "email")?)
                        .filter(|value| !value.is_empty());
                }
                PatchPath::Members | PatchPath::MembersByValue(_) => {
                    return Err(ScimError::invalid_path("members is not a user attribute."));
                }
            },
        }
    }
    fields.validate_subject(config, &existing.user_id)?;
    Ok(fields)
}

async fn cleanup_user_db<C: CatalogStore>(
    user_id: &ServiceUserId,
    transaction: &mut WriteTransaction<C>,
) -> ScimResult<Option<(DeletedUser, Vec<GrantSpec>)>> {
    let deleted = C::delete_user(user_id.clone(), transaction)
        .await
        .map_err(map_api_error)?;
    let Some(deleted) = deleted else {
        return Ok(None);
    };
    let revoked_grants = C::delete_grants_for_user_impl(user_id, transaction.transaction())
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "Failed to revoke user grants during SCIM delete");
            ScimError::internal("The provisioning operation failed.")
        })?;
    Ok(Some((deleted, revoked_grants)))
}

async fn cleanup_user_authorizer<A: Authorizer>(
    authorizer: &A,
    metadata: &ArcRequestMetadata,
    user_id: &ServiceUserId,
) -> ScimResult<()> {
    authorizer
        .delete_user(metadata, user_id.clone())
        .await
        .map_err(|error| {
            tracing::error!(error = %error.error, "Failed to clean up user in authorizer during SCIM delete");
            ScimError::internal("The provisioning operation failed.")
        })
}

async fn announce_user_delete(
    events: &EventDispatcher,
    metadata: ArcRequestMetadata,
    cleanup: Option<(DeletedUser, Vec<GrantSpec>)>,
) {
    let Some((deleted, revoked_grants)) = cleanup else {
        return;
    };
    events.user_deleted_async(UserDeletedEvent {
        user: Arc::new(deleted.user),
        request_metadata: Arc::clone(&metadata),
    });
    if !revoked_grants.is_empty() {
        events
            .grants_changed(GrantsChangedEvent::new(
                revoked_grants,
                Vec::new(),
                metadata,
            ))
            .await;
    }
}

pub(crate) async fn list_users<C: CatalogStore>(
    catalog: C::State,
    query: ScimListQuery,
) -> ScimResult<(Vec<ScimUser>, usize, ScimPagination)> {
    let filter = query.filter.as_deref().map(parse_user_filter).transpose()?;
    let pagination = query.pagination()?;
    let (users, total) =
        C::scim_list_users(filter, pagination.offset(), pagination.limit(), catalog)
            .await
            .map_err(|error| map_catalog_error(&error))?;
    Ok((
        users,
        usize::try_from(total).unwrap_or(usize::MAX),
        pagination,
    ))
}

pub(crate) async fn get_user<C: CatalogStore>(
    catalog: C::State,
    scim_id: Uuid,
) -> ScimResult<ScimUser> {
    C::scim_get_user(scim_id, catalog)
        .await
        .map_err(|error| map_catalog_error(&error))?
        .ok_or_else(|| ScimError::not_found(format!("User `{scim_id}` not found.")))
}

pub(crate) async fn create_user<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    config: &ScimRuntimeConfig,
    metadata: ArcRequestMetadata,
    request: ScimUserRequest,
) -> ScimResult<ScimUser>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let user_id = derive_user_id(config, &request)?;
    let fields = UserFields::from_request(config, &request)?;
    let events = context.v1_state.events.clone();
    let authorizer = &context.v1_state.authz;
    let mut transaction = WriteTransaction::<C>::begin(context.v1_state.catalog.clone())
        .await
        .map_err(map_api_error)?;
    let write = C::create_or_update_user(
        &user_id,
        &fields.display_name,
        fields.email.as_deref(),
        UserLastUpdatedWith::RoleProvider,
        UserType::Human,
        UserUpsertMode::Overwrite,
        transaction.transaction(),
    )
    .await
    .map_err(map_api_error)?;
    let mut user_write = None;
    let mut cleanup = None;
    if fields.active {
        user_write = write.write();
    } else {
        cleanup = cleanup_user_db::<C>(&user_id, &mut transaction).await?;
    }
    let scim_user = C::scim_create_user(
        &crate::service::NewScimUser {
            user_id: &user_id,
            user_name: &fields.user_name,
            external_id: fields.external_id.as_deref(),
            display_name: &fields.display_name,
            given_name: fields.given_name.as_deref(),
            family_name: fields.family_name.as_deref(),
            email: fields.email.as_deref(),
            active: fields.active,
        },
        &mut transaction,
    )
    .await
    .map_err(map_store_error)?;
    if cleanup.is_some() {
        cleanup_user_authorizer::<A>(authorizer, &metadata, &user_id).await?;
    }
    transaction.commit().await.map_err(map_api_error)?;
    if let Some(write) = user_write {
        events.users_written_async(Some(write), Some(&metadata));
    } else {
        announce_user_delete(&events, metadata, cleanup).await;
    }
    Ok(scim_user)
}

pub(crate) async fn replace_user<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    config: &ScimRuntimeConfig,
    metadata: ArcRequestMetadata,
    scim_id: Uuid,
    request: ScimUserRequest,
) -> ScimResult<ScimUser>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let existing = get_user::<C>(context.v1_state.catalog.clone(), scim_id).await?;
    let missing_subject = match config.subject_attribute {
        ScimSubjectAttribute::ExternalId => {
            request.external_id.as_deref().is_none_or(str::is_empty)
        }
        ScimSubjectAttribute::UserName => request.user_name.as_deref().is_none_or(str::is_empty),
    };
    if missing_subject {
        return Err(ScimError::mutability(
            "The configured subject attribute must not change for an existing user.",
        ));
    }
    let fields = UserFields::from_request(config, &request)?;
    fields.validate_subject(config, &existing.user_id)?;
    update_user_fields::<C, A, S>(context, metadata, existing, fields).await
}

pub(crate) async fn patch_user<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    config: &ScimRuntimeConfig,
    metadata: ArcRequestMetadata,
    scim_id: Uuid,
    operations: &[ParsedPatchOperation],
) -> ScimResult<ScimUser>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let existing = get_user::<C>(context.v1_state.catalog.clone(), scim_id).await?;
    let fields = apply_user_patch(config, &existing, operations)?;
    update_user_fields::<C, A, S>(context, metadata, existing, fields).await
}

async fn update_user_fields<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    metadata: ArcRequestMetadata,
    existing: ScimUser,
    fields: UserFields,
) -> ScimResult<ScimUser>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let events = context.v1_state.events.clone();
    let authorizer = &context.v1_state.authz;
    let mut transaction = WriteTransaction::<C>::begin(context.v1_state.catalog.clone())
        .await
        .map_err(map_api_error)?;
    let deactivating = existing.active && !fields.active;
    let mut user_write = None;
    let mut cleanup = None;
    if deactivating {
        cleanup = cleanup_user_db::<C>(&existing.user_id, &mut transaction).await?;
    } else if fields.active {
        let write = C::create_or_update_user(
            &existing.user_id,
            &fields.display_name,
            fields.email.as_deref(),
            UserLastUpdatedWith::RoleProvider,
            UserType::Human,
            UserUpsertMode::Overwrite,
            transaction.transaction(),
        )
        .await
        .map_err(map_api_error)?;
        user_write = write.write();
    }
    let updated = C::scim_update_user(
        existing.id,
        &ScimUserUpdate {
            user_name: Some(&fields.user_name),
            external_id: Some(fields.external_id.as_deref()),
            display_name: Some(&fields.display_name),
            given_name: Some(fields.given_name.as_deref()),
            family_name: Some(fields.family_name.as_deref()),
            email: Some(fields.email.as_deref()),
            active: Some(fields.active),
        },
        &mut transaction,
    )
    .await
    .map_err(map_store_error)?
    .ok_or_else(|| ScimError::not_found(format!("User `{}` not found.", existing.id)))?;
    if cleanup.is_some() {
        cleanup_user_authorizer::<A>(authorizer, &metadata, &existing.user_id).await?;
    }
    transaction.commit().await.map_err(map_api_error)?;
    if let Some(write) = user_write {
        events.users_written_async(Some(write), Some(&metadata));
    }
    announce_user_delete(&events, metadata, cleanup).await;
    Ok(updated)
}

pub(crate) async fn delete_user<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    metadata: ArcRequestMetadata,
    scim_id: Uuid,
) -> ScimResult<()>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let existing = get_user::<C>(context.v1_state.catalog.clone(), scim_id).await?;
    let events = context.v1_state.events.clone();
    let authorizer = &context.v1_state.authz;
    let mut transaction = WriteTransaction::<C>::begin(context.v1_state.catalog.clone())
        .await
        .map_err(map_api_error)?;
    let cleanup = if existing.active {
        cleanup_user_db::<C>(&existing.user_id, &mut transaction).await?
    } else {
        None
    };
    C::scim_delete_user(scim_id, &mut transaction)
        .await
        .map_err(|error| map_catalog_error(&error))?;
    if cleanup.is_some() {
        cleanup_user_authorizer::<A>(authorizer, &metadata, &existing.user_id).await?;
    }
    transaction.commit().await.map_err(map_api_error)?;
    announce_user_delete(&events, metadata, cleanup).await;
    Ok(())
}

#[derive(Debug, Clone)]
pub(crate) struct ScimGroupView {
    pub(crate) group: ScimGroup,
    pub(crate) members: Vec<ScimUser>,
}

pub(crate) fn ensure_catalog_role_assignments<A: Authorizer>(authorizer: &A) -> ScimResult<()> {
    if authorizer.role_assignments().is_some() {
        return Err(ScimError::unsupported(
            "SCIM group provisioning requires role assignments stored in the catalog.",
        ));
    }
    Ok(())
}

async fn resolve_group_members<C: CatalogStore>(
    catalog: C::State,
    members: &[ScimGroupMemberRequest],
) -> ScimResult<Vec<ScimUser>> {
    let mut seen = HashSet::new();
    let mut users = Vec::new();
    for member in members {
        let id = Uuid::parse_str(&member.value).map_err(|_| {
            ScimError::invalid_value(format!("Invalid group member id `{}`.", member.value))
        })?;
        if !seen.insert(id) {
            continue;
        }
        let user = C::scim_get_user(id, catalog.clone())
            .await
            .map_err(|error| map_catalog_error(&error))?
            .ok_or_else(|| {
                ScimError::invalid_value(format!("Unknown group member `{}`.", member.value))
            })?;
        if !user.active {
            continue;
        }
        users.push(user);
    }
    Ok(users)
}

async fn resolve_group_members_in_transaction<C: CatalogStore>(
    transaction: &mut WriteTransaction<C>,
    members: &[ScimGroupMemberRequest],
) -> ScimResult<Vec<ScimUser>> {
    let mut seen = HashSet::new();
    let mut users = Vec::new();
    for member in members {
        let id = Uuid::parse_str(&member.value).map_err(|_| {
            ScimError::invalid_value(format!("Invalid group member id `{}`.", member.value))
        })?;
        if !seen.insert(id) {
            continue;
        }
        let user = C::scim_get_user_in_transaction(id, transaction)
            .await
            .map_err(|error| map_catalog_error(&error))?
            .ok_or_else(|| {
                ScimError::invalid_value(format!("Unknown group member `{}`.", member.value))
            })?;
        if !user.active {
            continue;
        }
        users.push(user);
    }
    Ok(users)
}

struct GroupSyncOutcome {
    sync: crate::service::SyncRoleMembersResult,
    ident: ArcRoleIdent,
    member_user_ids: Vec<ArcUserId>,
}

async fn sync_group_role<C: CatalogStore>(
    project_id: &ArcProjectId,
    provider_id: &RoleProviderId,
    source_id: &RoleSourceId,
    display_name: &str,
    users: &[ScimUser],
    transaction: &mut WriteTransaction<C>,
) -> ScimResult<GroupSyncOutcome> {
    let ident = Arc::new(RoleIdent::new(
        Arc::new(provider_id.clone()),
        source_id.clone(),
    ));
    let member_user_ids: Vec<ArcUserId> = users
        .iter()
        .map(|user| Arc::new(user.user_id.clone()))
        .collect();
    let inputs: Vec<CatalogUserRoleAssignmentUser<'_>> = users
        .iter()
        .zip(&member_user_ids)
        .map(|(user, user_id)| CatalogUserRoleAssignmentUser {
            user_id,
            name: Some(user.display_name.as_str()),
            email: user.email.as_deref(),
            user_type: Some(UserType::Human),
            updated_with: UserLastUpdatedWith::RoleProvider,
        })
        .collect();
    let role = CatalogRoleForAssignment {
        ident: &ident,
        name: Some(display_name),
        description: None,
    };
    let sync = C::sync_role_members_by_ident(project_id, &role, &inputs, transaction)
        .await
        .map_err(|error| {
            let model = ErrorModel::from(error);
            if model.code == 409 {
                ScimError::conflict_unique(model.message)
            } else {
                tracing::error!(error = %model, "SCIM group role sync failed");
                ScimError::internal("The provisioning operation failed.")
            }
        })?;
    Ok(GroupSyncOutcome {
        sync,
        ident,
        member_user_ids,
    })
}

async fn announce_group_sync(
    events: &EventDispatcher,
    metadata: &ArcRequestMetadata,
    project_id: &ArcProjectId,
    outcome: GroupSyncOutcome,
) {
    let GroupSyncOutcome {
        sync,
        ident,
        member_user_ids,
    } = outcome;
    events.users_written_async(sync.user_writes, Some(metadata));
    let skipped: HashSet<ArcUserId> = sync
        .skipped_deleted
        .iter()
        .map(|member| Arc::clone(&member.user_id))
        .collect();
    let members = member_user_ids
        .into_iter()
        .filter(|user_id| !skipped.contains(user_id))
        .map(|user_id| AssignedUser { user_id })
        .collect();
    let list_result = Arc::new(ListRoleMembersResult {
        role_id: sync.role_id,
        project_id: project_id.clone(),
        role_ident: ident,
        members,
        last_synced_at: Some(sync.synced_at),
    });
    let event = RoleMembersSyncedEvent {
        added: sync
            .added
            .into_iter()
            .map(|member| member.user_id)
            .collect(),
        removed: sync
            .removed
            .into_iter()
            .map(|member| member.user_id)
            .collect(),
        synced_at: sync.synced_at,
        result: list_result,
    };
    events.role_members_synced(event).await;
}

async fn group_view<C: CatalogStore>(
    group: ScimGroup,
    catalog: C::State,
) -> ScimResult<ScimGroupView> {
    let members = C::scim_group_members(&group, catalog)
        .await
        .map_err(|error| map_catalog_error(&error))?;
    Ok(ScimGroupView { group, members })
}

async fn load_group_in_scope<C: CatalogStore>(
    catalog: C::State,
    config: &ScimRuntimeConfig,
    id: Uuid,
) -> ScimResult<ScimGroup> {
    let group = C::scim_get_group(id, catalog)
        .await
        .map_err(|error| map_catalog_error(&error))?
        .ok_or_else(|| ScimError::not_found(format!("Group `{id}` not found.")))?;
    if group.project_id != config.project_id || group.provider_id != config.provider_id {
        return Err(ScimError::not_found(format!("Group `{id}` not found.")));
    }
    Ok(group)
}

pub(crate) async fn list_groups<C: CatalogStore>(
    catalog: C::State,
    config: &ScimRuntimeConfig,
    query: ScimListQuery,
) -> ScimResult<(Vec<ScimGroupView>, usize, ScimPagination)> {
    let filter = query
        .filter
        .as_deref()
        .map(parse_group_filter)
        .transpose()?;
    let pagination = query.pagination()?;
    let (groups, total) = C::scim_list_groups(
        &config.project_id,
        &config.provider_id,
        filter,
        pagination.offset(),
        pagination.limit(),
        catalog.clone(),
    )
    .await
    .map_err(|error| map_catalog_error(&error))?;
    let mut views = Vec::with_capacity(groups.len());
    for group in groups {
        views.push(group_view::<C>(group, catalog.clone()).await?);
    }
    Ok((
        views,
        usize::try_from(total).unwrap_or(usize::MAX),
        pagination,
    ))
}

pub(crate) async fn get_group<C: CatalogStore>(
    catalog: C::State,
    config: &ScimRuntimeConfig,
    id: Uuid,
) -> ScimResult<ScimGroupView> {
    let group = load_group_in_scope::<C>(catalog.clone(), config, id).await?;
    group_view::<C>(group, catalog).await
}

fn synced_members(
    users: Vec<ScimUser>,
    sync: &crate::service::SyncRoleMembersResult,
) -> Vec<ScimUser> {
    let skipped: HashSet<ServiceUserId> = sync
        .skipped_deleted
        .iter()
        .map(|member| (*member.user_id).clone())
        .collect();
    let mut users: Vec<ScimUser> = users
        .into_iter()
        .filter(|user| !skipped.contains(&user.user_id))
        .collect();
    users.sort_by(|left, right| {
        left.user_name
            .cmp(&right.user_name)
            .then_with(|| left.id.cmp(&right.id))
    });
    users
}

pub(crate) async fn create_group<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    config: &ScimRuntimeConfig,
    metadata: ArcRequestMetadata,
    request: ScimGroupRequest,
) -> ScimResult<ScimGroupView>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    ensure_catalog_role_assignments(&context.v1_state.authz)?;
    let display_name = request
        .display_name
        .as_deref()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ScimError::invalid_value("displayName is required and must not be empty."))?
        .to_string();
    let external_id = request
        .external_id
        .as_deref()
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let id = Uuid::now_v7();
    let source_id = RoleSourceId::try_new(external_id.clone().unwrap_or_else(|| id.to_string()))
        .map_err(|error| ScimError::invalid_value(error.to_string()))?;
    let catalog = context.v1_state.catalog.clone();
    let users = resolve_group_members::<C>(catalog.clone(), &request.members).await?;
    let project_id = config.project_id.clone();
    let provider_id = config.provider_id.clone();
    let mut transaction = WriteTransaction::<C>::begin(catalog.clone())
        .await
        .map_err(map_api_error)?;
    let outcome = sync_group_role::<C>(
        &project_id,
        &provider_id,
        &source_id,
        &display_name,
        &users,
        &mut transaction,
    )
    .await?;
    let group = C::scim_create_group(
        &NewScimGroup {
            id,
            project_id: &project_id,
            provider_id: &provider_id,
            source_id: &source_id,
            display_name: &display_name,
            external_id: external_id.as_deref(),
        },
        &mut transaction,
    )
    .await
    .map_err(map_store_error)?;
    let members = synced_members(users, &outcome.sync);
    transaction.commit().await.map_err(map_api_error)?;
    announce_group_sync(&context.v1_state.events, &metadata, &project_id, outcome).await;
    Ok(ScimGroupView { group, members })
}

async fn apply_group_update<C: CatalogStore>(
    existing: &ScimGroup,
    display_name: &str,
    external_id: Option<&str>,
    users: Vec<ScimUser>,
    transaction: &mut WriteTransaction<C>,
) -> ScimResult<(ScimGroup, GroupSyncOutcome, Vec<ScimUser>)> {
    let outcome = sync_group_role::<C>(
        &existing.project_id,
        &existing.provider_id,
        &existing.source_id,
        display_name,
        &users,
        transaction,
    )
    .await?;
    let members = synced_members(users, &outcome.sync);
    let updated = C::scim_update_group(existing.id, display_name, external_id, transaction)
        .await
        .map_err(map_store_error)?
        .ok_or_else(|| ScimError::not_found(format!("Group `{}` not found.", existing.id)))?;
    Ok((updated, outcome, members))
}

async fn update_group_with_members<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    metadata: ArcRequestMetadata,
    existing: ScimGroup,
    display_name: String,
    external_id: Option<String>,
    users: Vec<ScimUser>,
) -> ScimResult<ScimGroupView>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let mut transaction = WriteTransaction::<C>::begin(context.v1_state.catalog.clone())
        .await
        .map_err(map_api_error)?;
    let (updated, outcome, members) = apply_group_update::<C>(
        &existing,
        &display_name,
        external_id.as_deref(),
        users,
        &mut transaction,
    )
    .await?;
    transaction.commit().await.map_err(map_api_error)?;
    announce_group_sync(
        &context.v1_state.events,
        &metadata,
        &existing.project_id,
        outcome,
    )
    .await;
    Ok(ScimGroupView {
        group: updated,
        members,
    })
}

pub(crate) async fn replace_group<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    config: &ScimRuntimeConfig,
    metadata: ArcRequestMetadata,
    id: Uuid,
    request: ScimGroupRequest,
) -> ScimResult<ScimGroupView>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    ensure_catalog_role_assignments(&context.v1_state.authz)?;
    let existing = load_group_in_scope::<C>(context.v1_state.catalog.clone(), config, id).await?;
    let display_name = request
        .display_name
        .as_deref()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ScimError::invalid_value("displayName is required and must not be empty."))?
        .to_string();
    let external_id = request
        .external_id
        .as_deref()
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let users =
        resolve_group_members::<C>(context.v1_state.catalog.clone(), &request.members).await?;
    update_group_with_members::<C, A, S>(
        context,
        metadata,
        existing,
        display_name,
        external_id,
        users,
    )
    .await
}

fn parse_group_member_values(value: Option<&Value>) -> ScimResult<Vec<String>> {
    let Some(Value::Array(items)) = value else {
        return Err(ScimError::invalid_value(
            "Group members must be an array of member objects.",
        ));
    };
    items
        .iter()
        .map(|item| {
            item.get("value")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
                .ok_or_else(|| {
                    ScimError::invalid_value("Each group member must have a non-empty value.")
                })
        })
        .collect()
}

fn apply_group_object(
    display_name: &mut String,
    external_id: &mut Option<String>,
    member_values: &mut Vec<String>,
    value: Option<&Value>,
) -> ScimResult<()> {
    let Some(Value::Object(map)) = value else {
        return Err(ScimError::invalid_value(
            "PATCH root value must be an object.",
        ));
    };
    for (key, value) in map {
        match key.as_str() {
            "displayName" => {
                *display_name = match value {
                    Value::String(value) if !value.is_empty() => value.clone(),
                    _ => {
                        return Err(ScimError::invalid_value(
                            "displayName must be a non-empty string.",
                        ));
                    }
                };
            }
            "externalId" => {
                *external_id = match value {
                    Value::Null => None,
                    Value::String(value) if value.is_empty() => None,
                    Value::String(value) => Some(value.clone()),
                    _ => {
                        return Err(ScimError::invalid_value(
                            "externalId must be a string or null.",
                        ));
                    }
                };
            }
            "members" => {
                *member_values = parse_group_member_values(Some(value))?;
            }
            _ => {}
        }
    }
    Ok(())
}

fn apply_group_patch(
    existing: &ScimGroup,
    existing_members: &[ScimUser],
    operations: &[ParsedPatchOperation],
) -> ScimResult<(String, Option<String>, Vec<String>)> {
    let mut display_name = existing.display_name.clone();
    let mut external_id = existing.external_id.clone();
    let mut member_values: Vec<String> = existing_members
        .iter()
        .map(|user| user.id.to_string())
        .collect();
    for operation in operations {
        match operation.op {
            PatchOpKind::Remove => match &operation.path {
                PatchPath::ExternalId => external_id = None,
                PatchPath::Members => member_values.clear(),
                PatchPath::MembersByValue(value) => {
                    let member_id = Uuid::parse_str(value).map_err(|_| {
                        ScimError::invalid_value(format!("Invalid group member id `{value}`."))
                    })?;
                    let canonical = member_id.to_string();
                    if !member_values.iter().any(|item| item == &canonical) {
                        return Err(ScimError::invalid_value(format!(
                            "Unknown group member `{value}`."
                        )));
                    }
                    member_values.retain(|item| item != &canonical);
                }
                PatchPath::DisplayName => {
                    return Err(ScimError::invalid_value("displayName cannot be removed."));
                }
                _ => {
                    return Err(ScimError::invalid_path(
                        "Unsupported PATCH path for a group.",
                    ));
                }
            },
            PatchOpKind::Add | PatchOpKind::Replace => match &operation.path {
                PatchPath::Root => apply_group_object(
                    &mut display_name,
                    &mut external_id,
                    &mut member_values,
                    operation.value.as_ref(),
                )?,
                PatchPath::DisplayName => {
                    let value = parse_string_value(operation.value.as_ref(), "displayName")?;
                    if value.is_empty() {
                        return Err(ScimError::invalid_value("displayName must not be empty."));
                    }
                    display_name = value;
                }
                PatchPath::ExternalId => {
                    external_id =
                        parse_optional_string_value(operation.value.as_ref(), "externalId")?;
                }
                PatchPath::Members => {
                    let values = parse_group_member_values(operation.value.as_ref())?;
                    if matches!(operation.op, PatchOpKind::Add) {
                        member_values.extend(values);
                    } else {
                        member_values = values;
                    }
                }
                _ => {
                    return Err(ScimError::invalid_path(
                        "Unsupported PATCH path for a group.",
                    ));
                }
            },
        }
    }
    Ok((display_name, external_id, member_values))
}

pub(crate) async fn patch_group<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    config: &ScimRuntimeConfig,
    metadata: ArcRequestMetadata,
    id: Uuid,
    operations: &[ParsedPatchOperation],
) -> ScimResult<ScimGroupView>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    ensure_catalog_role_assignments(&context.v1_state.authz)?;
    let catalog = context.v1_state.catalog.clone();
    let existing = load_group_in_scope::<C>(catalog.clone(), config, id).await?;
    let mut transaction = WriteTransaction::<C>::begin(catalog)
        .await
        .map_err(map_api_error)?;
    let existing_members = C::scim_group_members_in_transaction(&existing, &mut transaction)
        .await
        .map_err(|error| map_catalog_error(&error))?;
    let (display_name, external_id, member_values) =
        apply_group_patch(&existing, &existing_members, operations)?;
    let member_requests: Vec<ScimGroupMemberRequest> = member_values
        .into_iter()
        .map(|value| ScimGroupMemberRequest {
            value,
            _display: None,
            _reference: None,
        })
        .collect();
    let users =
        resolve_group_members_in_transaction::<C>(&mut transaction, &member_requests).await?;
    let (updated, outcome, members) = apply_group_update::<C>(
        &existing,
        &display_name,
        external_id.as_deref(),
        users,
        &mut transaction,
    )
    .await?;
    transaction.commit().await.map_err(map_api_error)?;
    announce_group_sync(
        &context.v1_state.events,
        &metadata,
        &existing.project_id,
        outcome,
    )
    .await;
    Ok(ScimGroupView {
        group: updated,
        members,
    })
}

pub(crate) async fn delete_group<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    config: &ScimRuntimeConfig,
    metadata: ArcRequestMetadata,
    id: Uuid,
) -> ScimResult<()>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    ensure_catalog_role_assignments(&context.v1_state.authz)?;
    let catalog = context.v1_state.catalog.clone();
    let existing = load_group_in_scope::<C>(catalog.clone(), config, id).await?;
    let ident = Arc::new(RoleIdent::new(
        Arc::new(existing.provider_id.clone()),
        existing.source_id.clone(),
    ));
    let role = match C::get_role_by_ident(existing.project_id.clone(), ident, catalog.clone()).await
    {
        Ok(role) => Some(role),
        Err(GetRoleByIdentError::RoleIdentNotFoundInProject(_)) => None,
        Err(error) => {
            tracing::error!(error = %error, "Failed to resolve SCIM group role for delete");
            return Err(ScimError::internal("The provisioning operation failed."));
        }
    };
    let mut transaction = WriteTransaction::<C>::begin(catalog.clone())
        .await
        .map_err(map_api_error)?;
    if let Some(role) = &role {
        crate::service::role_delete::lock_role_and_count_grants::<C>(
            &existing.project_id,
            role.id,
            &mut transaction,
        )
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "Failed to lock SCIM group role for delete");
            ScimError::internal("The provisioning operation failed.")
        })?;
        crate::service::role_delete::delete_role_rows::<C>(
            &existing.project_id,
            role.ident.provider_id(),
            role.id,
            &mut transaction,
        )
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "Failed to delete SCIM group role");
            ScimError::internal("The provisioning operation failed.")
        })?;
    }
    C::scim_delete_group(id, &mut transaction)
        .await
        .map_err(|error| map_catalog_error(&error))?;
    transaction.commit().await.map_err(map_api_error)?;
    if let Some(role) = role {
        if let Err(error) = context
            .v1_state
            .authz
            .delete_role(metadata.as_ref(), role.id)
            .await
        {
            tracing::error!(error = %error.error, "Failed to clean up SCIM group role in authorizer");
        }
        context
            .v1_state
            .events
            .role_deleted(DeleteRoleEvent {
                role,
                request_metadata: metadata,
            })
            .await;
    }
    Ok(())
}
