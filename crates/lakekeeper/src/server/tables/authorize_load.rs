use iceberg::TableIdent;
use iceberg_ext::catalog::rest::{ErrorModel, IcebergErrorResponse};

use crate::{
    api::iceberg::types::ReferencingView,
    config::MatchedEngines,
    service::{UserId, authz::AuthzBadRequest},
};

#[derive(thiserror::Error, Debug)]
#[error("Referenced-by chain of {depth} views exceeds the maximum depth of {max_depth} views")]
pub(crate) struct ReferencedByDepthExceeded {
    pub(crate) depth: usize,
    pub(crate) max_depth: usize,
}

impl From<ReferencedByDepthExceeded> for IcebergErrorResponse {
    fn from(value: ReferencedByDepthExceeded) -> Self {
        let typ = "ReferencedByDepthExceeded";
        let boxed = Box::new(value);
        let message = boxed.to_string();

        ErrorModel::bad_request(message, typ, Some(boxed)).into()
    }
}

#[derive(thiserror::Error, Debug)]
#[error("A referenced-by chain must not contain the object being loaded")]
pub(crate) struct ReferencedByContainsTarget;

impl From<ReferencedByContainsTarget> for IcebergErrorResponse {
    fn from(value: ReferencedByContainsTarget) -> Self {
        let typ = "ReferencedByContainsTarget";
        let boxed = Box::new(value);
        let message = boxed.to_string();

        ErrorModel::bad_request(message, typ, Some(boxed)).into()
    }
}

/// Bounds the client-supplied `referenced_by` chain to `max_depth` views.
///
/// Every entry widens the authorization work for the request: it is loaded and
/// decided with the target tabular. The bound is checked on
/// the raw supplied list, before [`effective_referenced_by`] narrows it — so it
/// is a property of the request, not of engine trust, and an untrusted caller
/// whose chain would have been ignored is rejected just the same. Deduplication
/// happens downstream; the client controls the raw depth, so that is what is
/// capped.
///
/// `max_depth` is taken as an argument rather than read from the global config
/// so that callers pass `CONFIG.referenced_by.max_nesting_depth` explicitly and
/// the wiring is observable in tests.
pub(crate) fn validate_referenced_by_depth(
    referenced_by: Option<&[ReferencingView]>,
    max_depth: usize,
) -> Result<(), ReferencedByDepthExceeded> {
    let depth = referenced_by.map_or(0, <[ReferencingView]>::len);
    if depth > max_depth {
        return Err(ReferencedByDepthExceeded { depth, max_depth });
    }
    Ok(())
}

/// Validates a client-supplied `referenced_by` chain: its depth, then the
/// identifier of every entry, then that no entry names `target`, the object
/// being loaded. Nothing can reference itself; the chain authorization relies
/// on the target being its last entry.
///
/// Entries are held to the same identifier rules as the target of the request
/// (`MAX_NAMESPACE_DEPTH`, no `.` in namespace parts, no empty parts or name).
/// Without this, the cap would bound the *number* of entries but not their
/// *size*: a chain of legal length whose entries carry deeply nested namespace
/// idents still expands in the parent-path CTE of `get_namespaces_by_name`.
/// Nothing legitimate is rejected — namespace creation enforces the same rules,
/// so an entry that fails here cannot name a view that exists.
///
/// Depth is checked first, so the per-entry loop is itself bounded.
pub(crate) fn validate_referenced_by(
    referenced_by: Option<&[ReferencingView]>,
    target: &TableIdent,
    max_depth: usize,
) -> crate::api::Result<()> {
    validate_referenced_by_depth(referenced_by, max_depth)?;
    let views = referenced_by.unwrap_or(&[]);
    for view in views {
        super::validate_table_or_view_ident(view.as_ref())?;
    }
    if views.iter().any(|view| view.as_ref() == target) {
        return Err(ReferencedByContainsTarget.into());
    }
    Ok(())
}

/// Filters `referenced_by` based on engine presence. Without a trusted engine
/// we cannot determine the DEFINER/INVOKER security model, so the parameter
/// is ignored.
pub(crate) fn effective_referenced_by<'a>(
    referenced_by: Option<&'a [ReferencingView]>,
    engines: &MatchedEngines,
) -> Option<&'a [ReferencingView]> {
    if referenced_by.is_some() && !engines.is_trusted() {
        tracing::debug!(
            "referenced-by parameter ignored: no trusted engine configured for this request"
        );
    }
    referenced_by.filter(|_| engines.is_trusted())
}

/// The user that the owner property of a DEFINER view names: `owner` in the `IdP` of the
/// request's token, which is the `IdP` that issued the engine's identity.
pub(crate) fn definer_owner_user_id(
    token_idp_id: Option<&str>,
    owner: &str,
) -> Result<UserId, AuthzBadRequest> {
    let idp_id = token_idp_id.ok_or_else(|| {
        AuthzBadRequest::new("DEFINER view requires token with IdP ID".to_string())
    })?;
    let subject = limes::Subject::new(Some(idp_id.to_string()), owner.to_string());
    UserId::try_new(subject).map_err(|e| {
        AuthzBadRequest::new(format!(
            "Invalid owner '{owner}' in DEFINER view property: {e}"
        ))
    })
}

#[cfg(test)]
mod tests {
    use http::StatusCode;
    use iceberg::{NamespaceIdent, TableIdent};

    use super::*;
    use crate::server::namespace::MAX_NAMESPACE_DEPTH;

    fn referencing_views(n: usize) -> Vec<ReferencingView> {
        (0..n)
            .map(|i| {
                ReferencingView::new(TableIdent::new(
                    NamespaceIdent::new("ns".to_string()),
                    format!("view_{i}"),
                ))
            })
            .collect()
    }

    #[test]
    fn test_validate_referenced_by_depth_accepts_none_and_empty() {
        validate_referenced_by_depth(None, 0).unwrap();
        validate_referenced_by_depth(Some(&[]), 0).unwrap();
    }

    /// The limit governing the check is the one passed in, not a hardcoded
    /// value: each case uses a different bound and the accepted depth tracks it.
    #[test]
    fn test_validate_referenced_by_depth_boundary() {
        for max_depth in [0, 1, 3, 10] {
            let at_limit = referencing_views(max_depth);
            validate_referenced_by_depth(Some(&at_limit), max_depth)
                .unwrap_or_else(|_| panic!("a chain of exactly {max_depth} is accepted"));

            let over_limit = referencing_views(max_depth + 1);
            let err = validate_referenced_by_depth(Some(&over_limit), max_depth)
                .expect_err("one over the limit is rejected");
            assert_eq!(err.depth, max_depth + 1);
            assert_eq!(err.max_depth, max_depth);

            let response = IcebergErrorResponse::from(err);
            assert_eq!(response.error.code, StatusCode::BAD_REQUEST.as_u16());
            assert_eq!(response.error.r#type, "ReferencedByDepthExceeded");
            // The rendered message carries both numbers, not just the fields.
            assert_eq!(
                response.error.message,
                format!(
                    "Referenced-by chain of {} views exceeds the maximum depth of {max_depth} views",
                    max_depth + 1
                )
            );
        }
    }

    fn unrelated_target() -> TableIdent {
        TableIdent::new(NamespaceIdent::new("ns".to_string()), "target".to_string())
    }

    fn deep_view(depth: usize) -> ReferencingView {
        let parts: Vec<String> = (0..depth).map(|i| format!("ns{i}")).collect();
        ReferencingView::new(TableIdent::new(
            NamespaceIdent::from_vec(parts).unwrap(),
            "v".to_string(),
        ))
    }

    /// Entries are held to the same identifier rules as the request target, so
    /// the cap bounds the size of a chain and not merely its length.
    #[test]
    fn test_validate_referenced_by_rejects_oversized_entry_idents() {
        let ok = [deep_view(MAX_NAMESPACE_DEPTH as usize)];
        validate_referenced_by(Some(&ok), &unrelated_target(), 10)
            .expect("an entry at the namespace limit is accepted");

        let too_deep = [deep_view(MAX_NAMESPACE_DEPTH as usize + 1)];
        let err = validate_referenced_by(Some(&too_deep), &unrelated_target(), 10)
            .expect_err("an entry past the namespace limit is rejected");
        assert_eq!(err.error.code, StatusCode::BAD_REQUEST.as_u16());
        assert_eq!(err.error.r#type, "NamespaceDepthExceeded");
    }

    /// Depth is checked before the per-entry loop, so an over-deep chain of
    /// oversized entries reports the chain error and never walks the entries.
    #[test]
    fn test_validate_referenced_by_checks_depth_before_entries() {
        let over: Vec<ReferencingView> = (0..11)
            .map(|_| deep_view(MAX_NAMESPACE_DEPTH as usize + 1))
            .collect();
        let err =
            validate_referenced_by(Some(&over), &unrelated_target(), 10).expect_err("rejected");
        assert_eq!(err.error.r#type, "ReferencedByDepthExceeded");
    }

    /// The object being loaded cannot reference itself, wherever it appears in
    /// the chain.
    #[test]
    fn test_validate_referenced_by_rejects_the_target() {
        let target = unrelated_target();
        let other = ReferencingView::new(TableIdent::new(
            NamespaceIdent::new("ns".to_string()),
            "other".to_string(),
        ));
        let chains = [
            vec![ReferencingView::new(target.clone())],
            vec![other.clone(), ReferencingView::new(target.clone())],
            vec![ReferencingView::new(target.clone()), other.clone()],
        ];
        for chain in chains {
            let err = validate_referenced_by(Some(&chain), &target, 10)
                .expect_err("a chain naming the target is rejected");
            assert_eq!(err.error.code, StatusCode::BAD_REQUEST.as_u16());
            assert_eq!(err.error.r#type, "ReferencedByContainsTarget");
            assert_eq!(
                err.error.message,
                "A referenced-by chain must not contain the object being loaded"
            );
        }
        validate_referenced_by(Some(&[other]), &target, 10).expect("other views are accepted");
        validate_referenced_by(None, &target, 10).expect("no chain is accepted");
    }

    /// Depth is checked first, so an over-deep chain that also names the target
    /// reports its depth.
    #[test]
    fn test_validate_referenced_by_checks_depth_before_the_target() {
        let target = TableIdent::new(NamespaceIdent::new("ns".to_string()), "view_0".to_string());
        let over_limit = referencing_views(11);
        let err = validate_referenced_by(Some(&over_limit), &target, 10).expect_err("rejected");
        assert_eq!(err.error.r#type, "ReferencedByDepthExceeded");
    }

    /// The bound is checked on the raw client-supplied list, before
    /// [`effective_referenced_by`] narrows it — so an untrusted caller, whose
    /// chain would otherwise be ignored entirely, is rejected just the same.
    #[test]
    fn test_validate_referenced_by_depth_ignores_engine_trust() {
        let engines = MatchedEngines::default();
        assert!(!engines.is_trusted());

        let over_limit = referencing_views(11);
        assert!(effective_referenced_by(Some(&over_limit), &engines).is_none());
        validate_referenced_by_depth(Some(&over_limit), 10)
            .expect_err("rejected even though the chain would be ignored");
    }
}
