use std::sync::Arc;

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
            filter::parse_user_filter,
            patch::{ParsedPatchOperation, PatchOpKind, PatchPath},
            types::{
                ScimEmail, ScimListQuery, ScimPagination, ScimUserRequest,
            },
        },
    },
    config::{ScimRuntimeConfig, ScimSubjectAttribute},
    service::{
        CatalogBackendError, CatalogScimOps, CatalogStore, CatalogUserOps, DeletedUser,
        ScimStoreError, ScimUser, ScimUserUpdate, SecretStore, State,
        UserUpsertMode, WriteTransaction,
        authn::UserId as ServiceUserId,
        authz::{Authorizer, GrantSpec},
        events::{
            EventDispatcher, GrantsChangedEvent, UserDeletedEvent,
        },
    },
};


pub(crate) fn map_catalog_error(error: CatalogBackendError) -> ScimError {
    tracing::error!(error = %error, "SCIM catalog operation failed");
    ScimError::internal("The provisioning operation failed.")
}

pub(crate) fn map_store_error(error: ScimStoreError) -> ScimError {
    match error {
        ScimStoreError::Conflict { field, .. } => {
            ScimError::conflict_unique(format!("A SCIM resource with this {field} already exists."))
        }
        ScimStoreError::Backend(error) => map_catalog_error(error),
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
        ScimError::invalid_value(format!("A non-empty {field} is required to identify the user."))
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
            .ok_or_else(|| ScimError::invalid_value("userName is required and must not be empty."))?;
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
            given_name: request.name.as_ref().and_then(|name| name.given_name.clone()),
            family_name: request.name.as_ref().and_then(|name| name.family_name.clone()),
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

    fn validate_subject(&self, config: &ScimRuntimeConfig, user_id: &ServiceUserId) -> ScimResult<()> {
        let subject = self
            .subject(config)
            .ok_or_else(|| ScimError::invalid_value("The configured subject attribute must not be empty."))?;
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
            let emails: Vec<ScimEmail> = serde_json::from_value(value.cloned().unwrap_or(Value::Null))
                .map_err(|_| ScimError::invalid_value("emails must be an array of email objects."))?;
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
                    Value::String(value) if !value.is_empty() => fields.display_name = value.clone(),
                    Value::String(_) => {}
                    _ => {
                        return Err(ScimError::invalid_value(
                            "name.formatted must be a string.",
                        ));
                    }
                }
            }
            if let Some(given) = map.get("givenName") {
                fields.given_name = match given {
                    Value::Null => None,
                    Value::String(value) if value.is_empty() => None,
                    Value::String(value) => Some(value.clone()),
                    _ => {
                        return Err(ScimError::invalid_value(
                            "name.givenName must be a string.",
                        ));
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
        _ => Err(ScimError::invalid_value(
            "name must be an object or null.",
        )),
    }
}

fn apply_user_object(fields: &mut UserFields, value: Option<&Value>) -> ScimResult<()> {
    let Some(Value::Object(map)) = value else {
        return Err(ScimError::invalid_value(
            "PATCH root value must be an object.",
        ));
    };
    for (key, value) in map {
        match key.as_str() {
            "schemas" | "id" => {}
            "userName" => {
                let user_name = match value {
                    Value::String(value) if !value.is_empty() => value.clone(),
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
                PatchPath::Active | PatchPath::UserName | PatchPath::DisplayName => {
                    return Err(ScimError::invalid_value(
                        "Required user attributes cannot be removed.",
                    ));
                }
                PatchPath::Members | PatchPath::MembersByValue(_) => {
                    return Err(ScimError::invalid_path(
                        "members is not a user attribute.",
                    ));
                }
            },
            PatchOpKind::Add | PatchOpKind::Replace => match &operation.path {
                PatchPath::Root => apply_user_object(&mut fields, operation.value.as_ref())?,
                PatchPath::Active => {
                    fields.active = parse_bool_value(operation.value.as_ref())?;
                }
                PatchPath::UserName => {
                    let value = parse_string_value(operation.value.as_ref(), "userName")?;
                    if value.is_empty() {
                        return Err(ScimError::invalid_value(
                            "userName must not be empty.",
                        ));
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
                        return Err(ScimError::invalid_value(
                            "displayName must not be empty.",
                        ));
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
                    return Err(ScimError::invalid_path(
                        "members is not a user attribute.",
                    ));
                }
            },
        }
    }
    fields.validate_subject(config, &existing.user_id)?;
    Ok(fields)
}

async fn cleanup_user<C: CatalogStore, A: Authorizer>(
    authorizer: &A,
    metadata: &ArcRequestMetadata,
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
    authorizer
        .delete_user(metadata, user_id.clone())
        .await
        .map_err(|error| {
            tracing::error!(error = %error.error, "Failed to clean up user in authorizer during SCIM delete");
            ScimError::internal("The provisioning operation failed.")
        })?;
    Ok(Some((deleted, revoked_grants)))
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
    let filter = query
        .filter
        .as_deref()
        .map(parse_user_filter)
        .transpose()?;
    let pagination = query.pagination()?;
    let (users, total) = C::scim_list_users(
        filter,
        pagination.offset(),
        pagination.limit(),
        catalog,
    )
    .await
    .map_err(map_catalog_error)?;
    Ok((users, total as usize, pagination))
}

pub(crate) async fn get_user<C: CatalogStore>(
    catalog: C::State,
    scim_id: Uuid,
) -> ScimResult<ScimUser> {
    C::scim_get_user(scim_id, catalog)
        .await
        .map_err(map_catalog_error)?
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
    let mut transaction = WriteTransaction::<C>::begin(context.v1_state.catalog.clone())
        .await
        .map_err(map_api_error)?;
    let user_write = if fields.active {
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
        write.write()
    } else {
        None
    };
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
    transaction.commit().await.map_err(map_api_error)?;
    if let Some(write) = user_write {
        context
            .v1_state
            .events
            .users_written_async(Some(write), Some(&metadata));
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
    let reactivating = !existing.active && fields.active;
    let mut user_write = None;
    let mut cleanup = None;
    if deactivating {
        cleanup = cleanup_user::<C, A>(authorizer, &metadata, &existing.user_id, &mut transaction)
            .await?;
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
    transaction.commit().await.map_err(map_api_error)?;
    if reactivating || (fields.active && user_write.is_some()) {
        if let Some(write) = user_write {
            events.users_written_async(Some(write), Some(&metadata));
        }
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
        cleanup_user::<C, A>(authorizer, &metadata, &existing.user_id, &mut transaction).await?
    } else {
        None
    };
    C::scim_delete_user(scim_id, &mut transaction)
        .await
        .map_err(map_catalog_error)?;
    transaction.commit().await.map_err(map_api_error)?;
    announce_user_delete(&events, metadata, cleanup).await;
    Ok(())
}
