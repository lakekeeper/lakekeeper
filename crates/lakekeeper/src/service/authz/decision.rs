//! Per-decision authorization results and their contributing diagnostics.
//!
//! These types are authorizer-agnostic and contain no authorizer-specific
//! types, so they can live in the audit-event payload while each authorizer
//! maps its own diagnostics down to them.

use serde::{Deserialize, Serialize};

/// One authorization verdict together with the diagnostics that explain it.
///
/// Returned per checked `(resource, action)` tuple by the batch authorizer
/// methods. `allowed` is the decision; `determined_by` lists the factors that
/// determined it — matched policies, a system-authority override, or an
/// admission gate that would refuse the user.
/// `determined_by` is empty when the authorizer produces no per-decision
/// diagnostics (`AllowAll`, OpenFGA) or for a default-deny where no policy
/// matched. `evaluation_errors` lists the policies the authorizer skipped
/// because evaluating them failed; it is empty for an authorizer that reports
/// none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthorizationDecision {
    pub allowed: bool,
    pub determined_by: Vec<DeterminingFactor>,
    pub evaluation_errors: Vec<PolicyEvaluationError>,
}

impl AuthorizationDecision {
    /// An allow carrying no diagnostics.
    #[must_use]
    pub fn allow() -> Self {
        Self {
            allowed: true,
            determined_by: Vec::new(),
            evaluation_errors: Vec::new(),
        }
    }

    /// A deny carrying no diagnostics.
    #[must_use]
    pub fn deny() -> Self {
        Self {
            allowed: false,
            determined_by: Vec::new(),
            evaluation_errors: Vec::new(),
        }
    }

    /// A decision carrying the factors that determined it, and no evaluation errors.
    #[must_use]
    pub fn new(allowed: bool, determined_by: Vec<DeterminingFactor>) -> Self {
        Self {
            allowed,
            determined_by,
            evaluation_errors: Vec::new(),
        }
    }
}

/// Appends each of `items` that `list` does not hold yet, so that a factor or an error that
/// two decisions share is listed once.
pub(crate) fn push_missing<T: PartialEq>(list: &mut Vec<T>, items: impl IntoIterator<Item = T>) {
    for item in items {
        if !list.contains(&item) {
            list.push(item);
        }
    }
}

impl PartialEq<bool> for AuthorizationDecision {
    /// A decision compares equal to a `bool` by its verdict (`allowed`),
    /// ignoring diagnostics. Convenient for asserting allow/deny outcomes,
    /// including `Vec<AuthorizationDecision> == Vec<bool>` via the standard
    /// library's cross-type `Vec` equality.
    fn eq(&self, other: &bool) -> bool {
        self.allowed == *other
    }
}

impl From<bool> for AuthorizationDecision {
    /// A verdict with no diagnostics — for authorizers that produce only a
    /// boolean (`AllowAll`, OpenFGA) or call sites that have no trace.
    fn from(allowed: bool) -> Self {
        Self {
            allowed,
            determined_by: Vec::new(),
            evaluation_errors: Vec::new(),
        }
    }
}

/// A single factor that contributed to an authorization decision.
///
/// Discriminated by `type`: `policy` names a policy the authorizer matched,
/// `system-authority` records that a built-in authority tier decided the request, and
/// `admission-gate` records that an admission gate would refuse the user. The schema is
/// a closed `oneOf` over those three, so a further kind is a schema change that generated
/// clients have to be rebuilt for.
// Deliberately a plain comment, not a doc comment: `utoipa` copies doc comments into the
// public OpenAPI schema, and what follows is internal to this repository.
//
// Enum-tagged so new producers (restriction-profile matched rules, native OSS-authorizer
// diagnostics) add a variant here without restructuring the type.
//
// The audit log writes this type through `serde`, with the attributes below, so a record
// carries the same `type`-tagged kebab-case object the management API returns, absent
// optionals left out. Both schemas publish the kinds as a closed `oneOf`, so a new variant is
// a schema change in both.
#[derive(
    Clone,
    Debug,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    schemars::JsonSchema,
    strum_macros::VariantNames,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum DeterminingFactor {
    /// A policy that determined the decision, surfaced by a policy-based
    /// authorizer.
    #[cfg_attr(feature = "open-api", schema(title = "DeterminingFactorPolicy"))]
    #[serde(rename_all = "kebab-case")]
    Policy {
        /// Stable, authorizer-assigned identifier of the policy, such as a Cedar policy
        /// id. Always present.
        policy_id: String,
        /// Human-facing name the author gave the policy (e.g. a `@name` or
        /// `@id` annotation). Neither required nor guaranteed unique; absent
        /// when the author provided none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        /// Whether the policy permits or forbids.
        effect: PolicyEffect,
        /// Opaque origin of the policy (e.g. a policy-source identifier).
        /// Absent when the authorizer cannot attribute a source.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<String>,
    },
    /// An allow contributed by a built-in/system authority tier that takes
    /// precedence over normal authored policy — e.g. a recovery mechanism that
    /// lets a privileged system role act despite a policy that would otherwise
    /// forbid it. Its presence means the verdict rested on built-in authority
    /// rather than on a configured policy.
    #[cfg_attr(
        feature = "open-api",
        schema(title = "DeterminingFactorSystemAuthority")
    )]
    #[serde(rename_all = "kebab-case")]
    SystemAuthority {
        /// Opaque, authorizer-assigned identifier of the built-in authority
        /// tier that granted the action. Absent when none can be attributed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<String>,
        /// Human-facing reason the tier applied (e.g. an administrator
        /// lockout-recovery grant). Absent when the authorizer gives none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// The user would be refused at admission by this gate, so the request is
    /// denied whatever the policies say.
    #[cfg_attr(feature = "open-api", schema(title = "DeterminingFactorAdmissionGate"))]
    #[serde(rename_all = "kebab-case")]
    AdmissionGate {
        /// Name of the admission gate that would refuse the user.
        gate: String,
        /// The gate's check that refused the user. Absent when the gate names
        /// none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        check: Option<String>,
    },
}

/// Whether a determining policy permits or forbids.
#[crate::audit::audit_part(field = "effect", closed)]
#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    schemars::JsonSchema,
    strum_macros::VariantArray,
    strum_macros::VariantNames,
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum PolicyEffect {
    /// The policy grants the action.
    Permit,
    /// The policy denies the action.
    Forbid,
}

/// A policy the authorizer skipped for one decision, because evaluating it failed.
///
/// A skipped `forbid` policy can let a request through, so a decision lists them beside its
/// determining factors. It names the policy as a `policy` determining factor does, and what
/// failed. It carries no error message: a message can hold entity ids, attribute and tag
/// names, and raw values.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct PolicyEvaluationError {
    /// Stable, authorizer-assigned identifier of the policy. Always present.
    pub policy_id: String,
    /// Human-facing name the author gave the policy. Absent when the author provided none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Whether the policy permits or forbids.
    pub effect: PolicyEffect,
    /// Opaque origin of the policy. Absent when the authorizer cannot attribute a source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// What failed while the policy was evaluated: `entity-does-not-exist`,
    /// `attribute-does-not-exist`, `type-error`, `integer-overflow`, `extension-function-failed`,
    /// `recursion-limit` or `other`. A later release may add a kind.
    #[cfg_attr(feature = "open-api", schema(value_type = String))]
    pub kind: PolicyEvaluationErrorKind,
}

/// What failed while a policy was evaluated.
///
/// The values follow the spelling of the determining factors in the management API, hyphens
/// included, so they are marked `external_values`. The set is open: a later release may add a
/// kind.
#[crate::audit::audit_part(field = "kind", external_values)]
#[audit(rename_all = "kebab-case")]
#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    schemars::JsonSchema,
    strum_macros::VariantArray,
)]
#[serde(rename_all = "kebab-case")]
pub enum PolicyEvaluationErrorKind {
    /// The policy referred to an entity that does not exist.
    EntityDoesNotExist,
    /// The policy read an attribute that an entity or a record does not have.
    AttributeDoesNotExist,
    /// An operation in the policy got a value of the wrong type.
    TypeError,
    /// An arithmetic operation in the policy overflowed.
    IntegerOverflow,
    /// An extension function the policy called could not be found, or failed.
    ExtensionFunctionFailed,
    /// Evaluating the policy reached the authorizer's recursion limit.
    RecursionLimit,
    /// Any other failure.
    // A kind that a later release adds is read as this one.
    #[serde(other)]
    Other,
}
