use lakekeeper::service::{ScimGroupFilter, ScimUserFilter};
use uuid::Uuid;

use super::error::{ScimError, ScimResult};

/// A single supported SCIM filter expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ParsedFilter {
    Eq { attribute: String, value: String },
}

/// Parse the supported subset of the SCIM filter grammar: one `attr eq "value"`.
pub(crate) fn parse_filter(input: &str) -> ScimResult<ParsedFilter> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(ScimError::invalid_filter("Filter must not be empty."));
    }
    let attr_end = trimmed
        .find(char::is_whitespace)
        .ok_or_else(|| ScimError::invalid_filter("Filter must be `attribute eq \"value\"`."))?;
    let attribute = &trimmed[..attr_end];
    if attribute.is_empty() {
        return Err(ScimError::invalid_filter("Filter attribute is missing."));
    }
    let rest = trimmed[attr_end..].trim_start();
    let op_end = rest
        .find(char::is_whitespace)
        .ok_or_else(|| ScimError::invalid_filter("Filter must be `attribute eq \"value\"`."))?;
    let operator = &rest[..op_end];
    if !operator.eq_ignore_ascii_case("eq") {
        return Err(ScimError::invalid_filter(
            "Only the `eq` filter operator is supported.",
        ));
    }
    let value_raw = rest[op_end..].trim_start();
    let value = serde_json::from_str::<String>(value_raw)
        .map_err(|_| ScimError::invalid_filter("Filter value must be a quoted string."))?;
    Ok(ParsedFilter::Eq {
        attribute: attribute.to_string(),
        value,
    })
}

pub(crate) fn parse_user_filter(input: &str) -> ScimResult<ScimUserFilter> {
    let ParsedFilter::Eq { attribute, value } = parse_filter(input)?;
    if attribute.eq_ignore_ascii_case("userName") {
        Ok(ScimUserFilter::UserName(value))
    } else if attribute.eq_ignore_ascii_case("externalId") {
        Ok(ScimUserFilter::ExternalId(value))
    } else if attribute.eq_ignore_ascii_case("id") {
        Uuid::parse_str(&value)
            .map(ScimUserFilter::Id)
            .map_err(|_| ScimError::invalid_value("Filter `id` must be a UUID."))
    } else {
        Err(ScimError::invalid_filter(format!(
            "Unsupported user filter attribute `{attribute}`."
        )))
    }
}

pub(crate) fn parse_group_filter(input: &str) -> ScimResult<ScimGroupFilter> {
    let ParsedFilter::Eq { attribute, value } = parse_filter(input)?;
    if attribute.eq_ignore_ascii_case("displayName") {
        Ok(ScimGroupFilter::DisplayName(value))
    } else if attribute.eq_ignore_ascii_case("externalId") {
        Ok(ScimGroupFilter::ExternalId(value))
    } else if attribute.eq_ignore_ascii_case("id") {
        Uuid::parse_str(&value)
            .map(ScimGroupFilter::Id)
            .map_err(|_| ScimError::invalid_value("Filter `id` must be a UUID."))
    } else {
        Err(ScimError::invalid_filter(format!(
            "Unsupported group filter attribute `{attribute}`."
        )))
    }
}

#[cfg(test)]
mod tests {
    use lakekeeper::service::{RoleProviderId, RoleSourceId, ScimGroupFilter, ScimUserFilter};
    use uuid::Uuid;

    use super::*;

    #[test]
    fn parse_filter_accepts_supported_eq() {
        let parsed = parse_filter(r#"userName eq "alice\"b""#).unwrap();
        assert_eq!(
            parsed,
            ParsedFilter::Eq {
                attribute: "userName".to_string(),
                value: "alice\"b".to_string(),
            }
        );
    }

    #[test]
    fn filter_attributes_and_operator_are_case_insensitive() {
        assert_eq!(
            parse_user_filter(r#"USERNAME EQ "Alice@Example.CoM""#).unwrap(),
            ScimUserFilter::UserName("Alice@Example.CoM".to_string())
        );
        assert_eq!(
            parse_group_filter(r#"DisplayName eQ "Data Eng""#).unwrap(),
            ScimGroupFilter::DisplayName("Data Eng".to_string())
        );
    }

    #[test]
    fn parse_filter_rejects_unsupported_operator_and_compound() {
        for input in [
            r#"userName co "a""#,
            r#"userName eq "a" and active eq true"#,
            r#"userName eq "unterminated"#,
            "",
        ] {
            let err = parse_filter(input).unwrap_err();
            assert_eq!(err.status.as_u16(), 400, "{input}");
            assert_eq!(err.scim_type, Some("invalidFilter"), "{input}");
        }
    }

    #[test]
    fn user_and_group_filters_map_supported_attributes() {
        let id = Uuid::now_v7();
        assert_eq!(
            parse_user_filter(r#"userName eq "alice""#).unwrap(),
            ScimUserFilter::UserName("alice".to_string())
        );
        assert_eq!(
            parse_user_filter(r#"externalId eq "sub-1""#).unwrap(),
            ScimUserFilter::ExternalId("sub-1".to_string())
        );
        assert_eq!(
            parse_user_filter(&format!(r#"id eq "{id}""#)).unwrap(),
            ScimUserFilter::Id(id)
        );
        assert_eq!(
            parse_group_filter(r#"displayName eq "Data Eng""#).unwrap(),
            ScimGroupFilter::DisplayName("Data Eng".to_string())
        );
        assert_eq!(
            parse_group_filter(r#"externalId eq "group-1""#).unwrap(),
            ScimGroupFilter::ExternalId("group-1".to_string())
        );
        assert_eq!(
            parse_group_filter(&format!(r#"id eq "{id}""#)).unwrap(),
            ScimGroupFilter::Id(id)
        );
        let _ = (
            RoleProviderId::try_new("scim").unwrap(),
            RoleSourceId::try_new("x").unwrap(),
        );
        assert_eq!(
            parse_user_filter(r#"active eq "true""#)
                .unwrap_err()
                .scim_type,
            Some("invalidFilter")
        );
        assert_eq!(
            parse_user_filter(r#"id eq "not-a-uuid""#)
                .unwrap_err()
                .scim_type,
            Some("invalidValue")
        );
    }
}
