//! Rewriting of role userset subjects into a synthetic user with a contextual
//! `assignee` tuple, so relation checks see the role's managed-access context.

use lakekeeper::service::RoleId;
use openfga_client::client::TupleKey;

use crate::{
    entities::{OpenFgaEntity, ParseOpenFgaEntity},
    relations::RoleRelation,
};

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RewrittenSubject {
    pub(crate) user: String,
    pub(crate) contextual_tuple: Option<TupleKey>,
}

pub(crate) fn rewrite_role_userset(subject: &str) -> RewrittenSubject {
    let Some(role_object) = subject.strip_suffix("#assignee") else {
        return unchanged(subject);
    };
    if !role_object.starts_with("role:") {
        return unchanged(subject);
    }
    let Ok(role_id) = RoleId::parse_from_openfga(role_object) else {
        return unchanged(subject);
    };
    let synthetic = format!("user:{}", uuid::Uuid::now_v7());
    RewrittenSubject {
        user: synthetic.clone(),
        contextual_tuple: Some(TupleKey {
            user: synthetic,
            relation: RoleRelation::Assignee.to_string(),
            object: role_id.to_openfga(),
            condition: None,
        }),
    }
}

fn unchanged(subject: &str) -> RewrittenSubject {
    RewrittenSubject {
        user: subject.to_string(),
        contextual_tuple: None,
    }
}

#[cfg(test)]
mod tests {
    use lakekeeper::service::RoleId;
    use openfga_client::client::TupleKey;
    use uuid::Uuid;

    use super::*;
    use crate::entities::OpenFgaEntity;

    #[test]
    fn a_user_subject_is_left_unchanged() {
        assert_eq!(
            rewrite_role_userset("user:oidc~alice"),
            RewrittenSubject {
                user: "user:oidc~alice".into(),
                contextual_tuple: None,
            }
        );
    }

    #[test]
    fn a_role_userset_becomes_a_fresh_user_with_an_assignee_tuple() {
        let role_id = RoleId::new(Uuid::now_v7());
        let rewritten = rewrite_role_userset(&format!("{}#assignee", role_id.to_openfga()));
        let uuid = rewritten
            .user
            .strip_prefix("user:")
            .expect("synthetic user type");
        assert!(
            Uuid::parse_str(uuid).is_ok(),
            "synthetic id is a uuid: {}",
            rewritten.user
        );
        assert_eq!(
            rewritten.contextual_tuple,
            Some(TupleKey {
                user: rewritten.user.clone(),
                relation: "assignee".to_string(),
                object: role_id.to_openfga(),
                condition: None,
            })
        );
    }

    #[test]
    fn two_rewrites_of_the_same_role_get_distinct_users() {
        let subject = format!("{}#assignee", RoleId::new(Uuid::now_v7()).to_openfga());
        assert_ne!(
            rewrite_role_userset(&subject).user,
            rewrite_role_userset(&subject).user
        );
    }

    #[test]
    fn a_role_without_the_assignee_suffix_is_left_unchanged() {
        let role = RoleId::new(Uuid::now_v7()).to_openfga();
        assert_eq!(
            rewrite_role_userset(&role),
            RewrittenSubject {
                user: role,
                contextual_tuple: None,
            }
        );
    }

    #[test]
    fn a_malformed_role_userset_is_left_unchanged() {
        assert_eq!(
            rewrite_role_userset("role:not-a-uuid#assignee"),
            RewrittenSubject {
                user: "role:not-a-uuid#assignee".into(),
                contextual_tuple: None,
            }
        );
    }
}
