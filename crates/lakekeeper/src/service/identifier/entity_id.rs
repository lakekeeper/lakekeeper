use http::StatusCode;
use iceberg::TableIdent;
use iceberg_ext::catalog::rest::ErrorModel;
use uuid::Uuid;

pub use self::named_entity::NamedEntity;
use crate::{api::iceberg::v1::Prefix, service::DatabaseIntegrityError};

mod named_entity {
    use super::TableIdent;

    pub trait NamedEntity {
        fn into_name_parts(self) -> Vec<String>;
    }

    impl NamedEntity for TableIdent {
        fn into_name_parts(self) -> Vec<String> {
            self.namespace
                .inner()
                .into_iter()
                .chain(std::iter::once(self.name))
                .collect()
        }
    }
}

/// Defines a copyable id type that wraps a [`Uuid`](uuid::Uuid). It serializes as the bare
/// UUID, and its parse errors name the type. Attributes before the name, such as a doc comment,
/// go on the type.
///
/// ```
/// lakekeeper::define_id_type!(
///     /// Identifies a widget.
///     WidgetId
/// );
///
/// let id = WidgetId::new_random();
/// assert_eq!(serde_json::to_value(id).unwrap(), serde_json::json!(id.to_string()));
/// ```
#[macro_export]
macro_rules! define_id_type {
    ($(#[$attr:meta])* $name:ident) => {
        $(#[$attr])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Copy)]
        pub struct $name($crate::__private::uuid::Uuid);

        impl $name {
            #[must_use]
            pub fn new(id: $crate::__private::uuid::Uuid) -> Self {
                Self(id)
            }

            #[must_use]
            pub fn new_random() -> Self {
                Self($crate::__private::uuid::Uuid::now_v7())
            }

            fn from_str_with_code(
                s: &str,
                code: $crate::__private::http::StatusCode,
            ) -> ::std::result::Result<Self, $crate::api::ErrorModel> {
                Ok($name($crate::__private::uuid::Uuid::parse_str(s).map_err(|e| {
                    $crate::api::ErrorModel::builder()
                        .code(code.into())
                        .message(format!(
                            "Provided {} is not a valid UUID. Got: {s}",
                            stringify!($name)
                        ))
                        .r#type(concat!(stringify!($name), "IsNotUUID"))
                        .source(Some(Box::new(e)))
                        .build()
                })?))
            }

            /// Parses the ID from a string
            ///
            /// # Errors
            /// Returns `ErrorModel` with `BAD_REQUEST` status code if the string is not a valid UUID
            pub fn from_str_or_bad_request(
                s: &str,
            ) -> ::std::result::Result<Self, $crate::api::ErrorModel> {
                Self::from_str_with_code(s, $crate::__private::http::StatusCode::BAD_REQUEST)
            }

            /// Parses the ID from a string
            ///
            /// # Errors
            /// Returns `ErrorModel` with `INTERNAL_SERVER_ERROR` status code if the string is not a valid UUID
            pub fn from_str_or_internal(
                s: &str,
            ) -> ::std::result::Result<Self, $crate::api::ErrorModel> {
                Self::from_str_with_code(
                    s,
                    $crate::__private::http::StatusCode::INTERNAL_SERVER_ERROR,
                )
            }
        }

        impl ::std::ops::Deref for $name {
            type Target = $crate::__private::uuid::Uuid;

            fn deref(&self) -> &Self::Target {
                &self.0
            }
        }

        impl From<$crate::__private::uuid::Uuid> for $name {
            fn from(value: $crate::__private::uuid::Uuid) -> Self {
                Self(value)
            }
        }

        impl From<&$crate::__private::uuid::Uuid> for $name {
            fn from(value: &$crate::__private::uuid::Uuid) -> Self {
                Self(*value)
            }
        }

        impl From<$name> for $crate::__private::uuid::Uuid {
            fn from(value: $name) -> Self {
                value.0
            }
        }

        impl ::std::fmt::Display for $name {
            fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                write!(f, "{}", self.0)
            }
        }

        impl AsRef<$crate::__private::uuid::Uuid> for $name {
            fn as_ref(&self) -> &$crate::__private::uuid::Uuid {
                &self.0
            }
        }

        impl $crate::__private::serde::Serialize for $name {
            fn serialize<S>(&self, serializer: S) -> ::std::result::Result<S::Ok, S::Error>
            where
                S: $crate::__private::serde::Serializer,
            {
                $crate::__private::serde::Serialize::serialize(&self.0, serializer)
            }
        }

        // Deserialize is separately implemented to provide better error messages
        impl<'de> $crate::__private::serde::Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> ::std::result::Result<$name, D::Error>
            where
                D: $crate::__private::serde::Deserializer<'de>,
            {
                let s = <String as $crate::__private::serde::Deserialize>::deserialize(deserializer)?;
                Ok($name::from($crate::__private::uuid::Uuid::parse_str(&s).map_err(|_| {
                    <D::Error as $crate::__private::serde::de::Error>::custom(format!(
                        "Provided {} is not a valid UUID. Got {s}.",
                        stringify!($name),
                    ))
                })?))
            }
        }
    };
}

define_id_type!(ServerId);
define_id_type!(WarehouseId);
define_id_type!(ViewId);
define_id_type!(TableId);
define_id_type!(NamespaceId);
define_id_type!(RoleId);
define_id_type!(GenericTableId);
define_id_type!(TagDefinitionId);
define_id_type!(TagId);
define_id_type!(ConnectionId);
define_id_type!(ConnectionDatabaseSchemaId);
define_id_type!(ConnectionRelationId);
define_id_type!(ConnectionColumnId);
// Derived from a task schedule's project, warehouse, queue and key, so it stays the same when the
// schedule is deleted and created again.
define_id_type!(TaskScheduleId);

impl GenericTableId {
    #[must_use]
    pub fn into_uuid(self) -> uuid::Uuid {
        *self
    }
}

impl TryFrom<Prefix> for WarehouseId {
    type Error = ErrorModel;

    fn try_from(value: Prefix) -> Result<Self, Self::Error> {
        let prefix = uuid::Uuid::parse_str(value.as_str()).map_err(|e| {
            ErrorModel::builder()
                .code(StatusCode::BAD_REQUEST.into())
                .message(format!(
                    "Provided prefix is not a warehouse id. Expected UUID, got: {}",
                    value.as_str()
                ))
                .r#type("PrefixIsNotWarehouseID".to_string())
                .source(Some(Box::new(e)))
                .build()
        })?;
        Ok(WarehouseId(prefix))
    }
}

impl TryFrom<Option<Uuid>> for WarehouseId {
    type Error = ErrorModel;

    fn try_from(value: Option<Uuid>) -> Result<Self, Self::Error> {
        match value {
            Some(id) => Ok(WarehouseId(id)),
            None => Err(DatabaseIntegrityError::new("WarehouseId must not be null.").into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_serde() {
        let id = TableId::new_random();
        let serialized = serde_json::to_value(id).unwrap();
        assert_eq!(serialized, serde_json::json!(id.0.to_string()));
        let deserialized: TableId = serde_json::from_value(serialized).unwrap();
        assert_eq!(id, deserialized);
    }

    #[test]
    fn test_type_name_in_error() {
        let invalid_uuid = "not-a-uuid";
        let err = TableId::from_str_or_bad_request(invalid_uuid).unwrap_err();
        assert_eq!(err.code, StatusCode::BAD_REQUEST);
        assert_eq!(err.r#type, "TableIdIsNotUUID");
        assert_eq!(
            err.message,
            "Provided TableId is not a valid UUID. Got: not-a-uuid"
        );
        assert!(err.source.is_some());
    }

    #[test]
    fn test_try_from_option_uuid_to_warehouse_id_with_valid_uuid() {
        let uuid = Uuid::new_v4();
        let warehouse_id = WarehouseId::try_from(Some(uuid)).unwrap();
        assert_eq!(warehouse_id, WarehouseId::new(uuid));
    }

    #[test]
    fn test_try_from_option_uuid_to_warehouse_id_with_none_uuid() {
        let warehouse_id_error = WarehouseId::try_from(None).unwrap_err();
        assert_eq!(warehouse_id_error.r#type, "DatabaseIntegrityError");
    }
}
