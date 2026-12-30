//! The three shapes an audit record can have.
//!
//! A shape is what a consumer receives. `#[audit_part(shape = "...")]` writes its
//! `into_fields()`, the only code that encodes an audit record, which puts every field under its
//! own name in an [`AuditFields`], and `<shape>_keys!`, which lists those names in order. A
//! record carries `event_source`, `audit_format` and `record_type` before its fields.
//!
//! Every record names its shape in `record_type` and its producers in `emitters`, carries its
//! action and entity lists under one name whatever their length, and omits a field it has no
//! value for; nothing writes `null`.

use std::sync::Arc;

use serde::{Serialize, ser::SerializeMap as _};

use super::{
    AUDIT_FORMAT, Decision, EVENT_SOURCE, RecordType,
    parts::{
        ActionRecord, ActorRecord, DecisionRecord, Emitters, EntityRecord, ErrorRecord, EventId,
        HandlerContext, RecordTime, SplitRecord,
    },
    render::AuditJson,
};
use crate::{
    audit::{
        AnyWireStr, AuditEmitter, AuditPart, OperationValues, OutcomeValues, Vocabulary, Wire,
        audit_part,
    },
    request_metadata::{PrivilegeSource, RequestId, RequestMetadata},
    service::{
        admission::AdmissionTrigger,
        events::{
            AuthorizationFailureReason, EventDispatcher, OperationRecordData,
            OperationRecordedEvent, context::EntityType,
        },
    },
};

/// An authorization record: was this caller permitted to do these actions on these entities?
#[audit_part(shape = "authorization")]
#[derive(Debug, Clone, PartialEq)]
pub struct AuthorizationRecord<'a> {
    /// Every product that contributed to this record, keyed by its name, with the version of
    /// what it contributes: the one that assembled it and any whose vocabulary it carries.
    pub(crate) emitters: Emitters,
    /// This record's id, unique to it: the same on every copy of the line, so it can be used
    /// to remove duplicates. A UUIDv7, so ids sort roughly by time.
    pub(crate) event_id: EventId,
    /// Which part of a record this is, when the record is long and was split. Absent on a
    /// record that is whole.
    pub(crate) split: Option<SplitRecord>,
    /// The request this record belongs to: the `x-request-id` the caller sent, or the one
    /// Lakekeeper generated and returned in that header.
    pub(crate) request_id: RequestId,
    /// When the event happened, in UTC: when the request was decided or answered, not when
    /// the line was written.
    pub(crate) time: RecordTime,
    /// The actions the request asked for, always a list however many there are. When a record
    /// is split and this list is long, a part has in full the actions its entries are about, and
    /// of the others only the name, each name once.
    pub(crate) actions: Vec<ActionRecord>,
    /// The entities they were evaluated against, always a list. A part of a split record names
    /// those its entries are about.
    pub(crate) entities: Vec<EntityRecord<'a>>,
    /// Who made the request, as authentication established it.
    pub(crate) actor: ActorRecord,
    /// Which authority answered: the authorizer, or a bypass.
    pub(crate) privilege_source: Wire<PrivilegeSource>,
    /// The `User-Agent` header, verbatim and unverified. Absent when none was sent.
    pub(crate) user_agent: Option<&'a str>,
    /// The stated break-glass reason. Absent unless the caller claimed one.
    pub(crate) break_glass: Option<&'a str>,
    /// Handler-supplied detail about the request. Absent when the handler added none.
    pub(crate) context: Option<HandlerContext<'a>>,
    /// The decisions behind the answer, one entry each: the action the request asked for, what
    /// it needed besides, and what only shaped the answer. A listing has an entry for each
    /// object it shows, and for a hidden one only if a policy failed on it.
    pub(crate) authorizations: Vec<DecisionRecord<'a>>,
    /// How many objects a listing left out because the caller may not see them. Absent when the
    /// request decided on no listed object.
    pub(crate) hidden_objects: Option<u64>,
    /// How many decisions `authorizations` leaves out because they equal a listed one but for
    /// their object: whether the caller of a batch check may inspect another principal's
    /// permissions, allowed by the same policies. Absent when there are none.
    pub(crate) repeated_decisions: Option<u64>,
    /// The request's `Idempotency-Key`. Absent when the caller sent none.
    #[schemars(with = "Option<String>")]
    pub(crate) idempotency_key: Option<uuid::Uuid>,
    /// Whether the request was permitted.
    pub(crate) decision: Wire<Decision>,
    /// Why a denied record was denied, as the vocabulary spells it.
    pub(crate) failure_reason: Option<Wire<AuthorizationFailureReason>>,
    /// The type of the entity a denial is about, when the error names another one, such as the
    /// warehouse of a requested namespace that does not exist. The error names the requested
    /// entity, so that it does not tell the caller which one failed. Absent when the denial is
    /// about an entity the record names.
    pub(crate) failure_entity_type: Option<Wire<EntityType>>,
    /// The error the caller received. Present only on a denial that produced one.
    pub(crate) error: Option<ErrorRecord<'a>>,
}

/// A replay record: a retry answered from an idempotency record, so no authorization ran.
#[audit_part(shape = "replay")]
#[derive(Debug, Clone, PartialEq)]
pub struct ReplayRecord<'a> {
    /// Every product that contributed to this record, keyed by its name, with the version of
    /// what it contributes: the one that assembled it and any whose vocabulary it carries.
    pub(crate) emitters: Emitters,
    /// This record's id, unique to it: the same on every copy of the line, so it can be used
    /// to remove duplicates. A UUIDv7, so ids sort roughly by time.
    pub(crate) event_id: EventId,
    /// The request this record belongs to: the `x-request-id` the caller sent, or the one
    /// Lakekeeper generated and returned in that header.
    pub(crate) request_id: RequestId,
    /// When the event happened, in UTC: when the request was decided or answered, not when
    /// the line was written.
    pub(crate) time: RecordTime,
    /// The actions the replayed request named, always a list.
    pub(crate) actions: Vec<ActionRecord>,
    /// The entities it named, always a list. As the caller wrote them: a replay resolves
    /// nothing.
    pub(crate) entities: Vec<EntityRecord<'a>>,
    /// Who made the request, as authentication established it.
    pub(crate) actor: ActorRecord,
    /// Which authority would have answered, had one been asked.
    pub(crate) privilege_source: Wire<PrivilegeSource>,
    /// The `User-Agent` header, verbatim and unverified. Absent when none was sent.
    pub(crate) user_agent: Option<&'a str>,
    /// The key whose stored response was served. Always present: it is what makes this a
    /// replay.
    #[schemars(with = "String")]
    pub(crate) idempotency_key: uuid::Uuid,
}

/// Who and which request an operation record belongs to.
///
/// From the request it serves — a `&RequestMetadata`, or the `AdmissionTrigger` of an admission
/// gate — which names both. An operation no request triggered says so with
/// [`RecordOrigin::without_request`], so a record cannot lose its request by accident.
#[derive(Debug, Clone)]
pub struct RecordOrigin {
    actor: ActorRecord,
    request_id: Option<RequestId>,
}

impl RecordOrigin {
    /// An operation no request triggered: a background sync, or a lookup made for a user who
    /// is not the caller.
    #[must_use]
    pub fn without_request(actor: ActorRecord) -> Self {
        Self {
            actor,
            request_id: None,
        }
    }
}

impl RecordOrigin {
    /// The request `request`, with `actor` as its actor: the request's own, enriched.
    pub(crate) fn of_request(request: &RequestMetadata, actor: ActorRecord) -> Self {
        Self {
            actor,
            request_id: Some(request.request_id().clone()),
        }
    }
}

impl From<&RequestMetadata> for RecordOrigin {
    fn from(request: &RequestMetadata) -> Self {
        Self {
            actor: ActorRecord::from_request(request),
            request_id: Some(request.request_id().clone()),
        }
    }
}

impl From<AdmissionTrigger<'_>> for RecordOrigin {
    fn from(trigger: AdmissionTrigger<'_>) -> Self {
        Self {
            actor: trigger.actor_record(),
            request_id: Some(trigger.request_id().clone()),
        }
    }
}

/// An operation record: something the system did that touches identity or access, with no
/// permission decision of its own. The one shape any crate can dispatch.
///
/// `E` is the emitter. `operation`, `outcome` and `context` must all belong to it, or the
/// record does not compile; `E` is what stamps the emitter on the record.
#[derive(Debug)]
pub struct OperationRecord<E: AuditEmitter> {
    operation: AnyWireStr,
    time: RecordTime,
    origin: RecordOrigin,
    outcome: AnyWireStr,
    context: Option<AuditJson>,
    message: &'static str,
    _emitter: std::marker::PhantomData<E>,
}

impl<E: AuditEmitter> OperationRecord<E> {
    /// A record without context. Add one with [`OperationRecord::context`].
    ///
    /// `operation` and `outcome` come from the emitter's own vocabularies for those two
    /// fields, and each is accepted only in its own place.
    #[must_use]
    pub fn new<O, C>(operation: Wire<O>, origin: impl Into<RecordOrigin>, outcome: Wire<C>) -> Self
    where
        O: OperationValues + Vocabulary<Emitter = E>,
        C: OutcomeValues + Vocabulary<Emitter = E>,
    {
        Self {
            operation: operation.into(),
            time: RecordTime::now(),
            origin: origin.into(),
            outcome: outcome.into(),
            context: None,
            message: "Audit operation",
            _emitter: std::marker::PhantomData,
        }
    }

    /// Attach the operation's `context` object, an audit type of the same emitter.
    ///
    /// Taken by value like every other part of the record. Serialized here, so the record
    /// carries the tree and needs no second type parameter, and only while records are built
    /// (see [`crate::audit::enabled`]).
    #[must_use]
    #[allow(clippy::needless_pass_by_value)]
    pub fn context<C: AuditPart<Emitter = E>>(mut self, context: C) -> Self {
        if crate::audit::enabled() {
            self.context = Some(AuditJson::of(&context));
        }
        self
    }

    /// The human-readable `message` of the log line. Outside `audit_format`.
    #[must_use]
    pub fn message(mut self, message: &'static str) -> Self {
        self.message = message;
        self
    }

    /// Hand the record to every listener of `events`, the audit listener among them.
    ///
    /// Does nothing while no sink receives it (see [`crate::audit::enabled`]).
    /// Await it, or spawn it to keep the listeners off the caller's path.
    pub async fn dispatch(self, events: &EventDispatcher) {
        if !crate::audit::enabled() {
            return;
        }
        events.operation_recorded(self.into_event()).await;
    }

    /// The record with its emitter and vocabulary types erased, stamped with `E`.
    pub(crate) fn into_event(self) -> OperationRecordedEvent {
        OperationRecordedEvent {
            record: Arc::new(OperationRecordData {
                emitters: Emitters::of(crate::audit::EmitterStamp::of::<E>(), []),
                event_id: EventId::at(self.time),
                request_id: self.origin.request_id,
                time: self.time,
                operation: self.operation,
                actor: self.origin.actor,
                outcome: self.outcome,
                context: self.context,
                message: self.message,
            }),
        }
    }
}

/// An operation record: something the system did that touches identity or access, with no
/// permission decision of its own. Any emitter can produce one.
// Not generic, unlike the builder: the schema is derived from this struct and must not
// depend on an emitter type.
#[audit_part(shape = "operation")]
#[schemars(rename = "OperationRecord")]
#[derive(Debug)]
pub(super) struct OperationWire {
    /// Every product that contributed to this record, keyed by its name, with the version of
    /// what it contributes: the one that assembled it and any whose vocabulary it carries.
    emitters: Emitters,
    /// This record's id, unique to it: the same on every copy of the line, so it can be used
    /// to remove duplicates. A UUIDv7, so ids sort roughly by time.
    event_id: EventId,
    /// The request this record belongs to. Absent for an operation no request triggered.
    request_id: Option<RequestId>,
    /// When the operation happened, in UTC.
    time: RecordTime,
    /// What was done, from the emitter's own vocabulary.
    operation: AnyWireStr,
    /// Who made the request, as authentication established it.
    actor: ActorRecord,
    /// How it ended, from the emitter's own vocabulary.
    outcome: AnyWireStr,
    /// The operation's own detail. One shape per operation kind, each declared by its
    /// emitter; absent for an operation that carries none.
    #[schemars(with = "Option<serde_json::Value>")]
    context: Option<AuditJson>,
}

impl OperationWire {
    /// The record `event` carries, and the text of its log line.
    pub(super) fn from_event(event: OperationRecordedEvent) -> (Self, &'static str) {
        let record = Arc::unwrap_or_clone(event.record);
        (
            Self {
                emitters: record.emitters,
                event_id: record.event_id,
                request_id: record.request_id,
                time: record.time,
                operation: record.operation,
                actor: record.actor,
                outcome: record.outcome,
                context: record.context,
            },
            record.message,
        )
    }
}

/// A record's fields as JSON: built once per record and shared by every sink.
#[derive(Debug)]
pub struct AuditFields {
    /// The record's shape.
    record_type: RecordType,
    /// Every field that has a value, in struct order.
    fields: Vec<(&'static str, AuditJson)>,
}

/// Reference to [`AuditFields`] that can be cheaply cloned and shared.
pub type ArcAuditFields = Arc<AuditFields>;

impl AuditFields {
    /// Called only by the `into_fields` that `#[audit_part(shape = "...")]` writes.
    pub(crate) fn new(record_type: RecordType, fields: Vec<(&'static str, AuditJson)>) -> Self {
        Self {
            record_type,
            fields,
        }
    }

    /// The record's shape.
    #[must_use]
    pub fn record_type(&self) -> RecordType {
        self.record_type
    }

    /// The value of the field `key`, or `None` when the record has no value for it.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&AuditJson> {
        self.fields
            .iter()
            .find(|(field, _)| *field == key)
            .map(|(_, value)| value)
    }
}

/// The record as one JSON object: `event_source`, `audit_format`, `record_type`, then the
/// fields in order. This is what every sink other than the log sends.
impl Serialize for AuditFields {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.fields.len() + 3))?;
        map.serialize_entry("event_source", EVENT_SOURCE)?;
        map.serialize_entry("audit_format", AUDIT_FORMAT)?;
        map.serialize_entry("record_type", &self.record_type.as_wire())?;
        for (key, value) in &self.fields {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}
