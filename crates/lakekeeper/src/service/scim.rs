use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{Arc, LazyLock, Mutex, Weak},
    time::Duration,
};

use iceberg_ext::catalog::rest::ErrorModel;
use limes::Subject;
use serde_json::Value;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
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
        CatalogUserRoleAssignmentUser, DeletedUser, ListRoleMembersResult, NewScimGroup, RoleIdent,
        RoleProviderId, RoleSourceId, ScimGroup, ScimStoreError, ScimUser, ScimUserUpdate,
        SecretStore, State, UserUpsertMode, UserWrite, WriteTransaction,
        authn::{ArcUserId, UserId as ServiceUserId},
        authz::{Authorizer, GrantSpec},
        events::{
            DeleteRoleEvent, EventDispatcher, GrantsChangedEvent, RoleMembersSyncedEvent,
            UserDeletedEvent,
        },
        run_to_completion,
    },
};

pub(crate) fn map_catalog_error(error: &CatalogBackendError) -> ScimError {
    tracing::error!(error = %error, "SCIM catalog operation failed");
    ScimError::internal_with_reason(
        "The provisioning operation failed.",
        crate::service::events::AuthorizationFailureReason::InternalCatalogError,
    )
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
        ScimError::internal_with_reason(
            "The provisioning operation failed.",
            crate::service::events::AuthorizationFailureReason::InternalCatalogError,
        )
    } else {
        ScimError::invalid_value(error.message)
    }
}

fn map_api_error(error: iceberg_ext::catalog::rest::IcebergErrorResponse) -> ScimError {
    map_error_model(error.error)
}

fn map_transaction_error(error: &iceberg_ext::catalog::rest::IcebergErrorResponse) -> ScimError {
    tracing::error!(error = %error, "SCIM catalog transaction failed");
    ScimError::internal_with_reason(
        "The provisioning operation failed.",
        crate::service::events::AuthorizationFailureReason::InternalCatalogError,
    )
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

#[derive(Debug)]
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

fn object_field<'a>(map: &'a serde_json::Map<String, Value>, name: &str) -> Option<&'a Value> {
    map.iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value)
}

fn apply_name_value(fields: &mut UserFields, value: Option<&Value>) -> ScimResult<()> {
    match value {
        Some(Value::Null) => {
            fields.given_name = None;
            fields.family_name = None;
            Ok(())
        }
        Some(Value::Object(map)) => {
            if let Some(formatted) = object_field(map, "formatted") {
                match formatted {
                    Value::Null => {}
                    Value::String(value) if value.is_empty() => {}
                    Value::String(value) => fields.display_name.clone_from(value),
                    _ => {
                        return Err(ScimError::invalid_value("name.formatted must be a string."));
                    }
                }
            }
            if let Some(given) = object_field(map, "givenName") {
                fields.given_name = match given {
                    Value::Null => None,
                    Value::String(value) if value.is_empty() => None,
                    Value::String(value) => Some(value.clone()),
                    _ => {
                        return Err(ScimError::invalid_value("name.givenName must be a string."));
                    }
                };
            }
            if let Some(family) = object_field(map, "familyName") {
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
    let mut display_name_from_user_name = false;
    let mut explicit_display_name: Option<String> = None;
    let mut formatted_name: Option<String> = None;
    for (key, value) in map {
        if key.eq_ignore_ascii_case("userName") {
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
        } else if key.eq_ignore_ascii_case("externalId") {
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
        } else if key.eq_ignore_ascii_case("displayName") {
            match value {
                Value::Null => display_name_from_user_name = true,
                Value::String(value) if !value.is_empty() => {
                    display_name_from_user_name = false;
                    explicit_display_name = Some(value.clone());
                }
                _ => {
                    return Err(ScimError::invalid_value(
                        "displayName must be a non-empty string.",
                    ));
                }
            }
        } else if key.eq_ignore_ascii_case("name") {
            if let Some(Value::Object(name)) = Some(value)
                && let Some(Value::String(formatted)) = object_field(name, "formatted")
                && !formatted.is_empty()
            {
                formatted_name = Some(formatted.clone());
            }
            apply_name_value(fields, Some(value))?;
        } else if key.eq_ignore_ascii_case("emails") {
            apply_emails_value(fields, Some(value))?;
        } else if key.eq_ignore_ascii_case("active") {
            fields.active = parse_bool_value(Some(value))?;
        }
    }
    if let Some(explicit) = explicit_display_name {
        fields.display_name = explicit;
    } else if display_name_from_user_name {
        fields.display_name = formatted_name.unwrap_or_else(|| fields.user_name.clone());
    }
    Ok(())
}

fn email_type_matches(fields: &UserFields, r#type: Option<&str>) -> bool {
    match r#type {
        None => true,
        Some(selector) => fields.email.is_some() && selector.eq_ignore_ascii_case("work"),
    }
}

fn email_type_matches_for_add(r#type: Option<&str>) -> bool {
    match r#type {
        // An `add` may populate the empty work-email slot; any other selector does not
        // address the single work email this server stores.
        None => true,
        Some(selector) => selector.eq_ignore_ascii_case("work"),
    }
}

fn apply_email_value_patch(
    fields: &mut UserFields,
    op: PatchOpKind,
    r#type: Option<&str>,
    value: Option<&Value>,
) -> ScimResult<()> {
    let matched = if matches!(op, PatchOpKind::Add) {
        email_type_matches_for_add(r#type)
    } else {
        email_type_matches(fields, r#type)
    };
    if !matched {
        return Err(ScimError::no_target("No email matched the PATCH path."));
    }
    fields.email = Some(parse_string_value(value, "email")?).filter(|value| !value.is_empty());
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
                PatchPath::Emails => fields.email = None,
                PatchPath::EmailValue { r#type } => {
                    if email_type_matches(&fields, r#type.as_deref()) {
                        fields.email = None;
                    }
                }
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
                PatchPath::EmailValue { r#type } => apply_email_value_patch(
                    &mut fields,
                    operation.op,
                    r#type.as_deref(),
                    operation.value.as_ref(),
                )?,
                PatchPath::Members | PatchPath::MembersByValue(_) => {
                    return Err(ScimError::invalid_path("members is not a user attribute."));
                }
            },
        }
    }
    fields.validate_subject(config, &existing.user_id)?;
    Ok(fields)
}

type UserLifecycleLocks = Mutex<HashMap<String, Weak<AsyncMutex<()>>>>;

static USER_LIFECYCLE_LOCKS: LazyLock<UserLifecycleLocks> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Serialize SCIM lifecycle changes and authorizer cleanup for one Lakekeeper user.
///
/// This is a process-local lock held across the catalog transaction commit and the remote
/// authorizer delete. Within one replica a reactivation waits for an older cleanup, and
/// a retried cleanup rechecks the pending row before deleting in the authorizer, so new
/// grants cannot be deleted by an older deactivation. Across replicas the persisted
/// cleanup outbox still retries after commit, but an in-flight remote delete on another
/// replica is not serialized with a concurrent reactivation.
async fn lock_user_lifecycle(user_id: &ServiceUserId) -> OwnedMutexGuard<()> {
    let mutex = {
        let mut locks = USER_LIFECYCLE_LOCKS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        locks.retain(|_, weak| weak.strong_count() > 0);
        let key = user_id.to_string();
        let mutex = locks
            .get(&key)
            .and_then(Weak::upgrade)
            .unwrap_or_else(|| Arc::new(AsyncMutex::new(())));
        locks.insert(key, Arc::downgrade(&mutex));
        mutex
    };
    mutex.lock_owned().await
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

const DELETE_USER_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10);
const DELETE_USER_MAX_ATTEMPTS: u32 = 3;
const MAX_PENDING_CLEANUP_ROUNDS: usize = 3;

async fn cleanup_user_authorizer<A: Authorizer>(
    authorizer: &A,
    metadata: &ArcRequestMetadata,
    user_id: &ServiceUserId,
) -> ScimResult<()> {
    cleanup_user_authorizer_with_timeout(authorizer, metadata, user_id, DELETE_USER_ATTEMPT_TIMEOUT)
        .await
}

async fn cleanup_user_authorizer_with_timeout<A: Authorizer>(
    authorizer: &A,
    metadata: &ArcRequestMetadata,
    user_id: &ServiceUserId,
    attempt_timeout: Duration,
) -> ScimResult<()> {
    let mut last_error = None;
    for attempt in 1..=DELETE_USER_MAX_ATTEMPTS {
        match tokio::time::timeout(
            attempt_timeout,
            authorizer.delete_user(metadata, user_id.clone()),
        )
        .await
        {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(error)) => {
                last_error = Some(error.error);
            }
            Err(_) => {
                last_error = Some(ErrorModel::internal(
                    format!(
                        "Authorizer delete_user timed out after {}ms",
                        attempt_timeout.as_millis()
                    ),
                    "SCIM",
                    None,
                ));
            }
        }
        if attempt < DELETE_USER_MAX_ATTEMPTS {
            tokio::time::sleep(Duration::from_millis(10 * u64::from(attempt))).await;
        }
    }
    if let Some(error) = last_error {
        tracing::error!(error = %error, "Failed to clean up user in authorizer during SCIM delete");
    }
    Err(ScimError::internal_with_reason(
        "The provisioning operation failed.",
        crate::service::events::AuthorizationFailureReason::InternalAuthorizationError,
    ))
}

async fn cleanup_user_authorizer_until<A: Authorizer>(
    authorizer: &A,
    metadata: &ArcRequestMetadata,
    user_id: &ServiceUserId,
    deadline: tokio::time::Instant,
) -> ScimResult<()> {
    let mut last_error = None;
    for attempt in 1..=DELETE_USER_MAX_ATTEMPTS {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            break;
        }
        let remaining = deadline.saturating_duration_since(now);
        let attempt_timeout = remaining.min(DELETE_USER_ATTEMPT_TIMEOUT);
        let attempt_deadline = deadline.min(now + attempt_timeout);
        match tokio::time::timeout_at(
            attempt_deadline,
            authorizer.delete_user(metadata, user_id.clone()),
        )
        .await
        {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(error)) => {
                last_error = Some(error.error);
            }
            Err(_) => {
                last_error = Some(ErrorModel::internal(
                    format!(
                        "Authorizer delete_user timed out after {}ms",
                        attempt_timeout.as_millis()
                    ),
                    "SCIM",
                    None,
                ));
            }
        }
        if attempt < DELETE_USER_MAX_ATTEMPTS {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            let backoff = Duration::from_millis(10 * u64::from(attempt)).min(deadline - now);
            tokio::time::sleep(backoff).await;
        }
    }
    if let Some(error) = last_error {
        tracing::error!(error = %error, "Failed to clean up user in authorizer during SCIM delete");
    }
    Err(ScimError::internal_with_reason(
        "The provisioning operation failed.",
        crate::service::events::AuthorizationFailureReason::InternalAuthorizationError,
    ))
}

fn request_cleanup_deadline() -> tokio::time::Instant {
    let budget = (crate::CONFIG.max_request_time / 3).max(Duration::from_millis(1));
    tokio::time::Instant::now() + budget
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

/// Run the persisted authorizer cleanup for `user_id`, if one is pending.
///
/// The caller must hold the user's lifecycle lock. A successful remote delete removes
/// the pending row; a failed one leaves it for the next retry.
async fn cleanup_pending_user_authorizer<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    metadata: &ArcRequestMetadata,
    user_id: &ServiceUserId,
) -> ScimResult<()>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let Some(pending) =
        C::scim_get_pending_user_cleanup_by_user_id(user_id, context.v1_state.catalog.clone())
            .await
            .map_err(|error| map_catalog_error(&error))?
    else {
        return Ok(());
    };
    cleanup_user_authorizer::<A>(&context.v1_state.authz, metadata, user_id).await?;
    let mut transaction = WriteTransaction::<C>::begin(context.v1_state.catalog.clone())
        .await
        .map_err(|error| map_transaction_error(&error))?;
    C::scim_delete_pending_user_cleanup(user_id, pending.generation, &mut transaction)
        .await
        .map_err(|error| map_catalog_error(&error))?;
    transaction
        .commit()
        .await
        .map_err(|error| map_transaction_error(&error))
}

async fn cleanup_pending_user_authorizer_until<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    metadata: &ArcRequestMetadata,
    user_id: &ServiceUserId,
    deadline: tokio::time::Instant,
) -> ScimResult<()>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let Some(pending) =
        C::scim_get_pending_user_cleanup_by_user_id(user_id, context.v1_state.catalog.clone())
            .await
            .map_err(|error| map_catalog_error(&error))?
    else {
        return Ok(());
    };
    cleanup_user_authorizer_until::<A>(&context.v1_state.authz, metadata, user_id, deadline)
        .await?;
    let mut transaction = WriteTransaction::<C>::begin(context.v1_state.catalog.clone())
        .await
        .map_err(|error| map_transaction_error(&error))?;
    C::scim_delete_pending_user_cleanup(user_id, pending.generation, &mut transaction)
        .await
        .map_err(|error| map_catalog_error(&error))?;
    transaction
        .commit()
        .await
        .map_err(|error| map_transaction_error(&error))
}

/// Look up the Lakekeeper user id of a pending SCIM cleanup by the deleted SCIM id.
pub(crate) async fn pending_user_cleanup_user_id<C: CatalogStore>(
    catalog: C::State,
    scim_id: Uuid,
) -> ScimResult<Option<ServiceUserId>> {
    Ok(
        C::scim_get_pending_user_cleanup_by_scim_id(scim_id, catalog)
            .await
            .map_err(|error| map_catalog_error(&error))?
            .map(|pending| pending.user_id),
    )
}

/// Resume a pending authorizer cleanup for a SCIM user id, independent of the SCIM mapping.
pub(crate) async fn resume_pending_user_cleanup<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    metadata: ArcRequestMetadata,
    user_id: ServiceUserId,
    scim_id: Uuid,
) -> ScimResult<()>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let lifecycle_guard = lock_user_lifecycle(&user_id).await;
    let context = context.clone();
    run_to_completion(async move {
        let _lifecycle_guard = lifecycle_guard;
        let pending =
            C::scim_get_pending_user_cleanup_by_scim_id(scim_id, context.v1_state.catalog.clone())
                .await
                .map_err(|error| map_catalog_error(&error))?;
        let Some(pending) = pending else {
            return Ok(());
        };
        if pending.user_id != user_id {
            return Ok(());
        }
        cleanup_pending_user_authorizer::<C, A, S>(&context, &metadata, &user_id).await
    })
    .await
}

#[derive(typed_builder::TypedBuilder)]
struct FinishUserWrite<C: CatalogStore> {
    metadata: ArcRequestMetadata,
    user_id: ServiceUserId,
    transaction: WriteTransaction<C>,
    #[builder(default)]
    user_write: Option<UserWrite>,
    #[builder(default)]
    cleanup: Option<(DeletedUser, Vec<GrantSpec>)>,
    cleanup_authorizer: bool,
    lifecycle_guard: OwnedMutexGuard<()>,
}

async fn finish_user_write<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    finish: FinishUserWrite<C>,
) -> ScimResult<()>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let context = context.clone();
    let FinishUserWrite {
        metadata,
        user_id,
        transaction,
        user_write,
        cleanup,
        cleanup_authorizer,
        lifecycle_guard,
    } = finish;
    // Commit before touching the external authorizer so a failed commit leaves the
    // authorizer and the catalog unchanged. The commit, cleanup and events run on their
    // own task, so a request future dropped after the commit cannot skip either. The
    // lifecycle lock stays held until cleanup finishes, serializing it with reactivation.
    run_to_completion(async move {
        let _lifecycle_guard = lifecycle_guard;
        transaction
            .commit()
            .await
            .map_err(|error| map_transaction_error(&error))?;
        let cleanup_result = if cleanup_authorizer {
            cleanup_pending_user_authorizer::<C, A, S>(&context, &metadata, &user_id).await
        } else {
            Ok(())
        };
        let events = &context.v1_state.events;
        if let Some(write) = user_write {
            events.users_written_async(Some(write), Some(&metadata));
        } else {
            announce_user_delete(events, metadata, cleanup).await;
        }
        cleanup_result
    })
    .await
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
    let lifecycle_guard = lock_user_lifecycle(&user_id).await;
    let cleanup_deadline = request_cleanup_deadline();
    // A retried POST after a failed post-commit cleanup must resume that cleanup even
    // when the existing SCIM mapping makes the create itself conflict.
    cleanup_pending_user_authorizer_until::<C, A, S>(
        context,
        &metadata,
        &user_id,
        cleanup_deadline,
    )
    .await?;
    let mut cleanup_rounds = 0usize;
    loop {
        let mut transaction = WriteTransaction::<C>::begin(context.v1_state.catalog.clone())
            .await
            .map_err(|error| map_transaction_error(&error))?;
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
        if fields.active {
            let pending = C::scim_get_pending_user_cleanup_by_user_id_in_transaction(
                &user_id,
                &mut transaction,
            )
            .await
            .map_err(|error| map_catalog_error(&error))?;
            if pending.is_some() {
                cleanup_rounds += 1;
                if cleanup_rounds > MAX_PENDING_CLEANUP_ROUNDS {
                    return Err(ScimError::internal(
                        "Pending authorizer cleanup did not clear; retry the request.",
                    ));
                }
                transaction
                    .rollback()
                    .await
                    .map_err(|error| map_transaction_error(&error))?;
                cleanup_pending_user_authorizer_until::<C, A, S>(
                    context,
                    &metadata,
                    &user_id,
                    cleanup_deadline,
                )
                .await?;
                continue;
            }
        }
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
        let cleanup_authorizer = !fields.active;
        if cleanup_authorizer {
            C::scim_record_user_cleanup(&user_id, scim_user.id, &mut transaction)
                .await
                .map_err(|error| map_catalog_error(&error))?;
        }
        finish_user_write::<C, A, S>(
            context,
            FinishUserWrite::builder()
                .metadata(metadata)
                .user_id(user_id)
                .transaction(transaction)
                .user_write(user_write)
                .cleanup(cleanup)
                .cleanup_authorizer(cleanup_authorizer)
                .lifecycle_guard(lifecycle_guard)
                .build(),
        )
        .await?;
        return Ok(scim_user);
    }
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
    let existing_hint = C::scim_get_user(scim_id, context.v1_state.catalog.clone())
        .await
        .map_err(|error| map_catalog_error(&error))?
        .ok_or_else(|| ScimError::not_found(format!("User `{scim_id}` not found.")))?;
    fields.validate_subject(config, &existing_hint.user_id)?;
    let lifecycle_guard = lock_user_lifecycle(&existing_hint.user_id).await;
    let cleanup_deadline = request_cleanup_deadline();
    let mut cleanup_rounds = 0usize;
    loop {
        let mut transaction = WriteTransaction::<C>::begin(context.v1_state.catalog.clone())
            .await
            .map_err(|error| map_transaction_error(&error))?;
        let existing = C::scim_lock_user(scim_id, &mut transaction)
            .await
            .map_err(|error| map_catalog_error(&error))?
            .ok_or_else(|| ScimError::not_found(format!("User `{scim_id}` not found.")))?;
        fields.validate_subject(config, &existing.user_id)?;
        if fields.active {
            let pending = C::scim_get_pending_user_cleanup_by_user_id_in_transaction(
                &existing.user_id,
                &mut transaction,
            )
            .await
            .map_err(|error| map_catalog_error(&error))?;
            if pending.is_some() {
                cleanup_rounds += 1;
                if cleanup_rounds > MAX_PENDING_CLEANUP_ROUNDS {
                    return Err(ScimError::internal(
                        "Pending authorizer cleanup did not clear; retry the request.",
                    ));
                }
                let user_id = existing.user_id.clone();
                transaction
                    .rollback()
                    .await
                    .map_err(|error| map_transaction_error(&error))?;
                cleanup_pending_user_authorizer_until::<C, A, S>(
                    context,
                    &metadata,
                    &user_id,
                    cleanup_deadline,
                )
                .await?;
                continue;
            }
        }
        let (outcome, user_id) =
            apply_user_fields_update::<C>(&existing, &fields, &mut transaction).await?;
        finish_user_write::<C, A, S>(
            context,
            FinishUserWrite::builder()
                .metadata(metadata)
                .user_id(user_id)
                .transaction(transaction)
                .user_write(outcome.user_write)
                .cleanup(outcome.cleanup)
                .cleanup_authorizer(outcome.cleanup_authorizer)
                .lifecycle_guard(lifecycle_guard)
                .build(),
        )
        .await?;
        return Ok(outcome.updated);
    }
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
    let existing_hint = C::scim_get_user(scim_id, context.v1_state.catalog.clone())
        .await
        .map_err(|error| map_catalog_error(&error))?
        .ok_or_else(|| ScimError::not_found(format!("User `{scim_id}` not found.")))?;
    let lifecycle_guard = lock_user_lifecycle(&existing_hint.user_id).await;
    let cleanup_deadline = request_cleanup_deadline();
    let mut cleanup_rounds = 0usize;
    loop {
        let mut transaction = WriteTransaction::<C>::begin(context.v1_state.catalog.clone())
            .await
            .map_err(|error| map_transaction_error(&error))?;
        let existing = C::scim_lock_user(scim_id, &mut transaction)
            .await
            .map_err(|error| map_catalog_error(&error))?
            .ok_or_else(|| ScimError::not_found(format!("User `{scim_id}` not found.")))?;
        let fields = apply_user_patch(config, &existing, operations)?;
        if fields.active {
            let pending = C::scim_get_pending_user_cleanup_by_user_id_in_transaction(
                &existing.user_id,
                &mut transaction,
            )
            .await
            .map_err(|error| map_catalog_error(&error))?;
            if pending.is_some() {
                cleanup_rounds += 1;
                if cleanup_rounds > MAX_PENDING_CLEANUP_ROUNDS {
                    return Err(ScimError::internal(
                        "Pending authorizer cleanup did not clear; retry the request.",
                    ));
                }
                let user_id = existing.user_id.clone();
                transaction
                    .rollback()
                    .await
                    .map_err(|error| map_transaction_error(&error))?;
                cleanup_pending_user_authorizer_until::<C, A, S>(
                    context,
                    &metadata,
                    &user_id,
                    cleanup_deadline,
                )
                .await?;
                continue;
            }
        }
        let (outcome, user_id) =
            apply_user_fields_update::<C>(&existing, &fields, &mut transaction).await?;
        finish_user_write::<C, A, S>(
            context,
            FinishUserWrite::builder()
                .metadata(metadata)
                .user_id(user_id)
                .transaction(transaction)
                .user_write(outcome.user_write)
                .cleanup(outcome.cleanup)
                .cleanup_authorizer(outcome.cleanup_authorizer)
                .lifecycle_guard(lifecycle_guard)
                .build(),
        )
        .await?;
        return Ok(outcome.updated);
    }
}

struct UserUpdateOutcome {
    updated: ScimUser,
    user_write: Option<UserWrite>,
    cleanup: Option<(DeletedUser, Vec<GrantSpec>)>,
    cleanup_authorizer: bool,
}

async fn apply_user_fields_update<C: CatalogStore>(
    existing: &ScimUser,
    fields: &UserFields,
    transaction: &mut WriteTransaction<C>,
) -> ScimResult<(UserUpdateOutcome, ServiceUserId)> {
    let cleanup_authorizer = !fields.active;
    let mut user_write = None;
    let mut cleanup = None;
    if cleanup_authorizer {
        cleanup = cleanup_user_db::<C>(&existing.user_id, transaction).await?;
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
        transaction,
    )
    .await
    .map_err(map_store_error)?
    .ok_or_else(|| ScimError::not_found(format!("User `{}` not found.", existing.id)))?;
    if cleanup_authorizer {
        C::scim_record_user_cleanup(&existing.user_id, existing.id, transaction)
            .await
            .map_err(|error| map_catalog_error(&error))?;
    }
    Ok((
        UserUpdateOutcome {
            updated,
            user_write,
            cleanup,
            cleanup_authorizer,
        },
        existing.user_id.clone(),
    ))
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
    let Some(existing_hint) = C::scim_get_user(scim_id, context.v1_state.catalog.clone())
        .await
        .map_err(|error| map_catalog_error(&error))?
    else {
        let Some(user_id) =
            pending_user_cleanup_user_id::<C>(context.v1_state.catalog.clone(), scim_id).await?
        else {
            return Err(ScimError::not_found(format!("User `{scim_id}` not found.")));
        };
        return resume_pending_user_cleanup::<C, A, S>(context, metadata, user_id, scim_id).await;
    };
    let lifecycle_guard = lock_user_lifecycle(&existing_hint.user_id).await;
    let mut transaction = WriteTransaction::<C>::begin(context.v1_state.catalog.clone())
        .await
        .map_err(|error| map_transaction_error(&error))?;
    let Some(existing) = C::scim_lock_user(scim_id, &mut transaction)
        .await
        .map_err(|error| map_catalog_error(&error))?
    else {
        transaction
            .rollback()
            .await
            .map_err(|error| map_transaction_error(&error))?;
        drop(lifecycle_guard);
        let Some(user_id) =
            pending_user_cleanup_user_id::<C>(context.v1_state.catalog.clone(), scim_id).await?
        else {
            return Err(ScimError::not_found(format!("User `{scim_id}` not found.")));
        };
        return resume_pending_user_cleanup::<C, A, S>(context, metadata, user_id, scim_id).await;
    };
    // The management API can reactivate a soft-deleted catalog user without updating
    // scim_user.active, so DELETE always runs the idempotent catalog cleanup and uses
    // its actual result to decide whether a user_deleted event is emitted.
    let cleanup = cleanup_user_db::<C>(&existing.user_id, &mut transaction).await?;
    let cleanup_authorizer = if cleanup.is_some() {
        C::scim_record_user_cleanup(&existing.user_id, existing.id, &mut transaction)
            .await
            .map_err(|error| map_catalog_error(&error))?;
        true
    } else {
        C::scim_get_pending_user_cleanup_by_user_id_in_transaction(
            &existing.user_id,
            &mut transaction,
        )
        .await
        .map_err(|error| map_catalog_error(&error))?
        .is_some()
    };
    C::scim_delete_user(scim_id, &mut transaction)
        .await
        .map_err(|error| map_catalog_error(&error))?;
    finish_user_write::<C, A, S>(
        context,
        FinishUserWrite::builder()
            .metadata(metadata)
            .user_id(existing.user_id)
            .transaction(transaction)
            .cleanup(cleanup)
            .cleanup_authorizer(cleanup_authorizer)
            .lifecycle_guard(lifecycle_guard)
            .build(),
    )
    .await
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

#[derive(Debug, Clone)]
pub(crate) struct ScimGroupCreation {
    pub(crate) id: Uuid,
    pub(crate) source_id: RoleSourceId,
}

pub(crate) fn plan_group_creation(request: &ScimGroupRequest) -> ScimResult<ScimGroupCreation> {
    let external_id = request
        .external_id
        .as_deref()
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let id = Uuid::now_v7();
    let source_id = RoleSourceId::try_new(external_id.unwrap_or_else(|| id.to_string()))
        .map_err(|error| ScimError::invalid_value(error.to_string()))?;
    Ok(ScimGroupCreation { id, source_id })
}

pub(crate) async fn create_group<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    config: &ScimRuntimeConfig,
    metadata: ArcRequestMetadata,
    request: ScimGroupRequest,
    creation: ScimGroupCreation,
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
    let ScimGroupCreation { id, source_id } = creation;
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
    let context = context.clone();
    run_to_completion(async move {
        transaction.commit().await.map_err(map_api_error)?;
        announce_group_sync(&context.v1_state.events, &metadata, &project_id, outcome).await;
        Ok::<(), ScimError>(())
    })
    .await?;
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

fn ensure_group_external_id_unchanged(
    existing: &ScimGroup,
    external_id: Option<&str>,
) -> ScimResult<()> {
    if existing.external_id.as_deref() != external_id {
        return Err(ScimError::mutability(
            "externalId cannot be changed for an existing group.",
        ));
    }
    Ok(())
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
    let display_name = request
        .display_name
        .as_deref()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ScimError::invalid_value("displayName is required and must not be empty."))?
        .to_string();
    let requested_external_id = request.external_id.as_deref().map(str::to_string);
    let catalog = context.v1_state.catalog.clone();
    let mut transaction = WriteTransaction::<C>::begin(catalog)
        .await
        .map_err(map_api_error)?;
    let existing = C::scim_lock_group(id, &mut transaction)
        .await
        .map_err(|error| map_catalog_error(&error))?
        .ok_or_else(|| ScimError::not_found(format!("Group `{id}` not found.")))?;
    if existing.project_id != config.project_id || existing.provider_id != config.provider_id {
        return Err(ScimError::not_found(format!("Group `{id}` not found.")));
    }
    // PUT omitting externalId leaves the stored value in place; an explicit value
    // still has to match because the role source identity derives from it.
    let external_id = match requested_external_id {
        Some(external_id) => {
            ensure_group_external_id_unchanged(&existing, Some(external_id.as_str()))?;
            Some(external_id)
        }
        None => existing.external_id.clone(),
    };
    let users =
        resolve_group_members_in_transaction::<C>(&mut transaction, &request.members).await?;
    let (updated, outcome, members) = apply_group_update::<C>(
        &existing,
        &display_name,
        external_id.as_deref(),
        users,
        &mut transaction,
    )
    .await?;
    let project_id = existing.project_id;
    let context = context.clone();
    run_to_completion(async move {
        transaction.commit().await.map_err(map_api_error)?;
        announce_group_sync(&context.v1_state.events, &metadata, &project_id, outcome).await;
        Ok::<(), ScimError>(())
    })
    .await?;
    Ok(ScimGroupView {
        group: updated,
        members,
    })
}

fn parse_group_member_values(value: Option<&Value>) -> ScimResult<Vec<Uuid>> {
    let Some(Value::Array(items)) = value else {
        return Err(ScimError::invalid_value(
            "Group members must be an array of member objects.",
        ));
    };
    items
        .iter()
        .map(|item| {
            let value = item
                .as_object()
                .and_then(|map| object_field(map, "value"))
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    ScimError::invalid_value("Each group member must have a non-empty value.")
                })?;
            Uuid::parse_str(value).map_err(|_| {
                ScimError::invalid_value(format!("Invalid group member id `{value}`."))
            })
        })
        .collect()
}

fn apply_group_object(
    display_name: &mut String,
    external_id: &mut Option<String>,
    member_values: &mut BTreeSet<Uuid>,
    value: Option<&Value>,
    add_members: bool,
) -> ScimResult<()> {
    let Some(Value::Object(map)) = value else {
        return Err(ScimError::invalid_value(
            "PATCH root value must be an object.",
        ));
    };
    for (key, value) in map {
        if key.eq_ignore_ascii_case("displayName") {
            *display_name = match value {
                Value::String(value) if !value.is_empty() => value.clone(),
                _ => {
                    return Err(ScimError::invalid_value(
                        "displayName must be a non-empty string.",
                    ));
                }
            };
        } else if key.eq_ignore_ascii_case("externalId") {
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
        } else if key.eq_ignore_ascii_case("members") {
            let values = parse_group_member_values(Some(value))?;
            if add_members {
                member_values.extend(values);
            } else {
                member_values.clear();
                member_values.extend(values);
            }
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
    let mut member_values: BTreeSet<Uuid> = existing_members.iter().map(|user| user.id).collect();
    for operation in operations {
        match operation.op {
            PatchOpKind::Remove => match &operation.path {
                PatchPath::ExternalId => external_id = None,
                PatchPath::Members => member_values.clear(),
                PatchPath::MembersByValue(value) => {
                    let member_id = Uuid::parse_str(value).map_err(|_| {
                        ScimError::invalid_value(format!("Invalid group member id `{value}`."))
                    })?;
                    member_values.remove(&member_id);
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
                    matches!(operation.op, PatchOpKind::Add),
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
                        member_values.clear();
                        member_values.extend(values);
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
    Ok((
        display_name,
        external_id,
        member_values.into_iter().map(|id| id.to_string()).collect(),
    ))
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
    let mut transaction = WriteTransaction::<C>::begin(catalog)
        .await
        .map_err(map_api_error)?;
    let existing = C::scim_lock_group(id, &mut transaction)
        .await
        .map_err(|error| map_catalog_error(&error))?
        .ok_or_else(|| ScimError::not_found(format!("Group `{id}` not found.")))?;
    if existing.project_id != config.project_id || existing.provider_id != config.provider_id {
        return Err(ScimError::not_found(format!("Group `{id}` not found.")));
    }
    let existing_members = C::scim_group_members_in_transaction(&existing, &mut transaction)
        .await
        .map_err(|error| map_catalog_error(&error))?;
    let (display_name, external_id, member_values) =
        apply_group_patch(&existing, &existing_members, operations)?;
    ensure_group_external_id_unchanged(&existing, external_id.as_deref())?;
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
    let project_id = existing.project_id;
    let context = context.clone();
    run_to_completion(async move {
        transaction.commit().await.map_err(map_api_error)?;
        announce_group_sync(&context.v1_state.events, &metadata, &project_id, outcome).await;
        Ok::<(), ScimError>(())
    })
    .await?;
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
    let mut transaction = WriteTransaction::<C>::begin(catalog)
        .await
        .map_err(map_api_error)?;
    let existing = C::scim_lock_group(id, &mut transaction)
        .await
        .map_err(|error| map_catalog_error(&error))?
        .ok_or_else(|| ScimError::not_found(format!("Group `{id}` not found.")))?;
    if existing.project_id != config.project_id || existing.provider_id != config.provider_id {
        return Err(ScimError::not_found(format!("Group `{id}` not found.")));
    }
    let ident = RoleIdent::new(
        Arc::new(existing.provider_id.clone()),
        existing.source_id.clone(),
    );
    let role = C::get_role_by_ident_in_transaction(&existing.project_id, &ident, &mut transaction)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "Failed to resolve SCIM group role for delete");
            ScimError::internal("The provisioning operation failed.")
        })?;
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
    let context = context.clone();
    run_to_completion(async move {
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
        Ok::<(), ScimError>(())
    })
    .await
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use serde_json::json;

    use super::*;
    use crate::api::scim::patch::{ScimPatchRequest, parse_patch_request};

    fn test_config(subject_attribute: ScimSubjectAttribute) -> ScimRuntimeConfig {
        ScimRuntimeConfig {
            token: Arc::from("token"),
            idp_id: "oidc".to_string(),
            project_id: Arc::new(crate::service::ProjectId::new_random()),
            provider_id: RoleProviderId::new_unchecked("scim"),
            subject_attribute,
        }
    }

    fn test_user() -> ScimUser {
        let now = Utc::now();
        ScimUser {
            id: Uuid::now_v7(),
            user_id: ServiceUserId::new_unchecked("oidc", "subject-1"),
            user_name: "alice@example.com".to_string(),
            external_id: Some("subject-1".to_string()),
            display_name: "Alice".to_string(),
            given_name: Some("Alice".to_string()),
            family_name: Some("Example".to_string()),
            email: Some("alice@example.com".to_string()),
            active: true,
            created_at: now,
            updated_at: now,
        }
    }

    fn patch_ops(value: Value) -> Vec<ParsedPatchOperation> {
        let request: ScimPatchRequest = serde_json::from_value(value).unwrap();
        parse_patch_request(&request).unwrap()
    }

    #[tokio::test]
    async fn cleanup_user_authorizer_times_out_each_attempt() {
        let (authorizer, barrier) =
            crate::service::authz::tests::HidingAuthorizer::new().with_delete_user_barrier();
        let metadata = Arc::new(crate::api::RequestMetadata::new_unauthenticated());
        let user_id = ServiceUserId::new_unchecked("oidc", "subject-1");
        let error = cleanup_user_authorizer_with_timeout(
            &authorizer,
            &metadata,
            &user_id,
            Duration::from_millis(20),
        )
        .await
        .unwrap_err();
        assert_eq!(error.status, http::StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error.detail, "The provisioning operation failed.");
        assert_eq!(barrier.started(), 3);
        assert!(authorizer.deleted_users().is_empty());
    }

    #[test]
    fn user_patch_matches_email_type_selector() {
        let config = test_config(ScimSubjectAttribute::ExternalId);
        let existing = test_user();

        let replace_home = patch_ops(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "replace",
                "path": r#"emails[type eq "home"].value"#,
                "value": "home@example.com"
            }]
        }));
        let error = apply_user_patch(&config, &existing, &replace_home).unwrap_err();
        assert_eq!(error.status, http::StatusCode::BAD_REQUEST);
        assert_eq!(error.scim_type, Some("noTarget"));

        let replace_work = patch_ops(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "replace",
                "path": r#"emails[type eq "work"].value"#,
                "value": "new@example.com"
            }]
        }));
        let fields = apply_user_patch(&config, &existing, &replace_work).unwrap();
        assert_eq!(fields.email.as_deref(), Some("new@example.com"));

        let remove_home = patch_ops(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "remove",
                "path": r#"emails[type eq "home"].value"#
            }]
        }));
        let fields = apply_user_patch(&config, &existing, &remove_home).unwrap();
        assert_eq!(fields.email.as_deref(), Some("alice@example.com"));

        let remove_work = patch_ops(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "remove",
                "path": r#"emails[type eq "work"].value"#
            }]
        }));
        let fields = apply_user_patch(&config, &existing, &remove_work).unwrap();
        assert_eq!(fields.email, None);
    }

    #[test]
    fn user_patch_root_null_display_name_uses_final_user_name_in_any_key_order() {
        let config = test_config(ScimSubjectAttribute::ExternalId);
        let existing = test_user();
        for value in [
            json!({"userName": "renamed@example.com", "displayName": null}),
            json!({"displayName": null, "userName": "renamed@example.com"}),
        ] {
            let ops = patch_ops(json!({
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
                "Operations": [{"op": "replace", "value": value}]
            }));
            let fields = apply_user_patch(&config, &existing, &ops).unwrap();
            assert_eq!(fields.user_name, "renamed@example.com");
            assert_eq!(fields.display_name, "renamed@example.com");
        }

        for value in [
            json!({"displayName": null, "name": {"formatted": "Alice Smith"}}),
            json!({"name": {"formatted": "Alice Smith"}, "displayName": null}),
        ] {
            let ops = patch_ops(json!({
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
                "Operations": [{"op": "replace", "value": value}]
            }));
            let fields = apply_user_patch(&config, &existing, &ops).unwrap();
            assert_eq!(fields.display_name, "Alice Smith");
        }

        let ops = patch_ops(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [
                {"op": "replace", "path": "userName", "value": "first@example.com"},
                {"op": "replace", "value": {"displayName": null}}
            ]
        }));
        let fields = apply_user_patch(&config, &existing, &ops).unwrap();
        assert_eq!(fields.user_name, "first@example.com");
        assert_eq!(fields.display_name, "first@example.com");

        let ops = patch_ops(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [
                {"op": "replace", "value": {"displayName": null}},
                {"op": "replace", "path": "userName", "value": "second@example.com"}
            ]
        }));
        let fields = apply_user_patch(&config, &existing, &ops).unwrap();
        assert_eq!(fields.user_name, "second@example.com");
        assert_eq!(fields.display_name, "alice@example.com");
    }

    #[test]
    fn user_patch_add_work_email_populates_empty_slot_and_home_does_not_match() {
        let config = test_config(ScimSubjectAttribute::ExternalId);
        let existing = test_user();

        let add_home_existing = patch_ops(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "add",
                "path": r#"emails[type eq "home"].value"#,
                "value": "home@example.com"
            }]
        }));
        let error = apply_user_patch(&config, &existing, &add_home_existing).unwrap_err();
        assert_eq!(error.status, http::StatusCode::BAD_REQUEST);
        assert_eq!(error.scim_type, Some("noTarget"));

        let clear = patch_ops(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{"op": "remove", "path": "emails"}]
        }));
        let existing = {
            let fields = apply_user_patch(&config, &existing, &clear).unwrap();
            ScimUser {
                email: fields.email,
                ..test_user()
            }
        };
        assert_eq!(existing.email, None);

        let replace_empty = patch_ops(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "replace",
                "path": r#"emails[type eq "work"].value"#,
                "value": "work@example.com"
            }]
        }));
        let error = apply_user_patch(&config, &existing, &replace_empty).unwrap_err();
        assert_eq!(error.status, http::StatusCode::BAD_REQUEST);
        assert_eq!(error.scim_type, Some("noTarget"));

        let add_home_empty = patch_ops(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "add",
                "path": r#"emails[type eq "home"].value"#,
                "value": "home@example.com"
            }]
        }));
        let error = apply_user_patch(&config, &existing, &add_home_empty).unwrap_err();
        assert_eq!(error.status, http::StatusCode::BAD_REQUEST);
        assert_eq!(error.scim_type, Some("noTarget"));

        let add_work_empty = patch_ops(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "add",
                "path": r#"emails[type eq "work"].value"#,
                "value": "work@example.com"
            }]
        }));
        let fields = apply_user_patch(&config, &existing, &add_work_empty).unwrap();
        assert_eq!(fields.email.as_deref(), Some("work@example.com"));

        let add_work_existing = patch_ops(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "add",
                "path": r#"emails[type eq "work"].value"#,
                "value": "work2@example.com"
            }]
        }));
        let fields = apply_user_patch(&config, &existing, &add_work_existing).unwrap();
        assert_eq!(fields.email.as_deref(), Some("work2@example.com"));

        let replace_work_existing = patch_ops(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "replace",
                "path": r#"emails[type eq "work"].value"#,
                "value": "work3@example.com"
            }]
        }));
        let fields = apply_user_patch(&config, &test_user(), &replace_work_existing).unwrap();
        assert_eq!(fields.email.as_deref(), Some("work3@example.com"));
    }

    #[test]
    fn user_patch_root_and_name_keys_are_case_insensitive() {
        let config = test_config(ScimSubjectAttribute::ExternalId);
        let existing = test_user();
        let ops = patch_ops(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [
                {
                    "op": "replace",
                    "value": {
                        "USERNAME": "alice2@example.com",
                        "DISPLAYNAME": "Alice Root",
                        "NAME": {"GIVENNAME": "Alicia", "FAMILYNAME": "Example"},
                        "EMAILS": [{"VALUE": "new@example.com", "TYPE": "work", "PRIMARY": true}],
                        "ACTIVE": false
                    }
                },
                {
                    "op": "replace",
                    "path": "NAME.FORMATTED",
                    "value": "Alicia Formatted"
                }
            ]
        }));
        let fields = apply_user_patch(&config, &existing, &ops).unwrap();
        assert_eq!(fields.user_name, "alice2@example.com");
        assert_eq!(fields.display_name, "Alicia Formatted");
        assert_eq!(fields.given_name.as_deref(), Some("Alicia"));
        assert_eq!(fields.family_name.as_deref(), Some("Example"));
        assert_eq!(fields.email.as_deref(), Some("new@example.com"));
        assert!(!fields.active);
    }

    #[test]
    fn group_patch_root_keys_and_add_members_are_case_insensitive() {
        let now = Utc::now();
        let existing_group = ScimGroup {
            id: Uuid::now_v7(),
            project_id: Arc::new(crate::service::ProjectId::new_random()),
            provider_id: RoleProviderId::new_unchecked("scim"),
            source_id: RoleSourceId::try_new("group-1").unwrap(),
            external_id: Some("group-1".to_string()),
            display_name: "Data Eng".to_string(),
            created_at: now,
            updated_at: now,
        };
        let existing_member = test_user();
        let added_member = Uuid::now_v7();
        let ops = patch_ops(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "add",
                "value": {
                    "DISPLAYNAME": "Data Eng 2",
                    "MEMBERS": [{"VALUE": added_member.to_string()}]
                }
            }]
        }));
        let (display_name, external_id, members) = apply_group_patch(
            &existing_group,
            std::slice::from_ref(&existing_member),
            &ops,
        )
        .unwrap();
        assert_eq!(display_name, "Data Eng 2");
        assert_eq!(external_id.as_deref(), Some("group-1"));
        assert_eq!(
            members,
            vec![existing_member.id.to_string(), added_member.to_string()]
        );
    }
}
