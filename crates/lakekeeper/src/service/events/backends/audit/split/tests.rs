use std::{collections::BTreeMap, sync::Arc};

use serde_json::{Value, json};

use super::{
    super::{
        AuditEventListener, assemble,
        enrichment::Enrichment,
        sink::{ArcAuditSink, AuditDelivery, AuditDispatch, AuditSink, LogSink},
    },
    *,
};
use crate::{
    audit::{
        capture::CapturedLogs,
        schema::audit_schema_for,
        validate::{assert_valid_record, contract_fields},
    },
    request_metadata::RequestMetadata,
    request_tracing::MAX_REQUEST_ID_BYTES,
    service::{
        authz::{
            ActionDescriptor, CatalogNamespaceAction, CatalogTableAction, DeterminingFactor,
            EventAction as _, PolicyEffect,
        },
        events::{
            Authorization, AuthorizationPurpose, AuthorizationSucceededEvent, EventListener as _,
            context::{
                APIEventActions as _, EntityDescriptor, EntityType, EventEntities,
                FIELD_NAME_TABLE_ID, IntrospectPermissions,
            },
        },
    },
};

fn table(name: &str) -> EntityDescriptor {
    EntityDescriptor::new(EntityType::Table).field(FIELD_NAME_TABLE_ID, &name)
}

/// The entry of a check `id` that reads `entity`, decided by a policy with an id of
/// `policy_len` bytes.
fn check(id: usize, entity: EntityDescriptor, policy_len: usize) -> Authorization {
    Authorization {
        id: Some(id.to_string()),
        purpose: AuthorizationPurpose::Requested,
        for_principal: None,
        action: CatalogTableAction::ReadData.action_descriptor(),
        entity,
        allowed: Some(true),
        determined_by: vec![DeterminingFactor::Policy {
            policy_id: "p".repeat(policy_len),
            name: None,
            effect: PolicyEffect::Permit,
            source: None,
        }],
        evaluation_errors: Vec::new(),
        refused_grants: Vec::new(),
    }
}

/// The event of a batch check with `entries` on `entities`.
fn batch_check(
    entities: Vec<EntityDescriptor>,
    entries: Vec<Authorization>,
) -> AuthorizationSucceededEvent {
    AuthorizationSucceededEvent {
        request_metadata: Arc::new(RequestMetadata::new_unauthenticated()),
        occurred_at: chrono::Utc::now(),
        entities: Arc::new(EventEntities::many(entities)),
        actions: Arc::new(IntrospectPermissions {}.event_actions()),
        extra_context: Arc::new(BTreeMap::new()),
        authorizations: Arc::new(entries),
        hidden_objects: None,
        repeated_decisions: None,
    }
}

/// The records `event` is written as, as JSON.
fn records(event: &AuthorizationSucceededEvent) -> Vec<Value> {
    into_parts(assemble::authorization_succeeded(
        event,
        &Enrichment::default(),
    ))
    .iter()
    .map(|fields| serde_json::to_value(fields).expect("a record serializes"))
    .collect()
}

fn list<'a>(record: &'a Value, field: &str) -> &'a [Value] {
    record[field].as_array().expect("a list")
}

fn check_ids(record: &Value) -> Vec<&str> {
    list(record, "authorizations")
        .iter()
        .map(|entry| entry["id"].as_str().expect("an id"))
        .collect()
}

fn table_ids(record: &Value) -> Vec<&str> {
    list(record, "entities")
        .iter()
        .map(|entity| entity["table_id"].as_str().expect("a table id"))
        .collect()
}

#[test]
fn a_record_under_the_limit_is_whole() {
    let entities = vec![table("a"), table("b"), table("a")];
    let entries = entities
        .iter()
        .enumerate()
        .map(|(id, entity)| check(id, entity.clone(), 10))
        .collect();
    let records = records(&batch_check(entities, entries));

    assert_eq!(records.len(), 1);
    assert_eq!(records[0].get("split"), None);
    assert_eq!(check_ids(&records[0]), ["0", "1", "2"]);
    assert_eq!(table_ids(&records[0]), ["a", "b", "a"]);
}

/// The limit is met to the byte: a record that fills it is whole, and one more byte splits it.
#[test]
fn a_record_is_split_only_when_it_is_over_the_limit() {
    let with_policy_of = |len| {
        records(&batch_check(
            vec![table("a"), table("b")],
            vec![check(0, table("a"), 10), check(1, table("b"), len)],
        ))
    };
    let shortest = with_policy_of(1);
    let fills_the_limit = MAX_RECORD_BYTES - json(&shortest[0]).len() + 1;

    let whole = with_policy_of(fills_the_limit);
    assert_eq!(whole.len(), 1);
    assert_eq!(json(&whole[0]).len(), MAX_RECORD_BYTES);
    assert_eq!(with_policy_of(fills_the_limit + 1).len(), 2);
}

#[test]
fn a_thousand_checks_are_split_into_parts_within_the_limit() {
    let names: Vec<String> = (0..1000).map(|id| format!("table-{id}")).collect();
    let entities: Vec<_> = names.iter().map(|name| table(name)).collect();
    let entries = entities
        .iter()
        .enumerate()
        .map(|(id, entity)| check(id, entity.clone(), 20))
        .collect();
    let event = batch_check(entities, entries);
    let parts = records(&event);
    let schema = audit_schema_for("lakekeeper");

    let total = parts.len();
    assert!(total > 1);
    let split_id = &parts[0]["split"]["id"];
    let mut event_ids = BTreeSet::from([split_id.as_str().expect("an id")]);
    for (position, part) in parts.iter().enumerate() {
        assert!(json(part).len() <= MAX_RECORD_BYTES);
        assert_eq!(
            part["split"],
            json!({"id": split_id, "index": position + 1, "total": total})
        );
        event_ids.insert(part["event_id"].as_str().expect("an id"));
        for repeated in ["request_id", "time", "actor", "decision", "emitters"] {
            assert_eq!(part[repeated], parts[0][repeated]);
        }
        assert_eq!(
            part["actions"],
            json!([{"action_name": "introspect_permissions"}])
        );
        assert_eq!(part.get("hidden_objects"), parts[0].get("hidden_objects"));
        let expected: Vec<String> = check_ids(part)
            .iter()
            .map(|id| format!("table-{id}"))
            .collect();
        assert_eq!(table_ids(part), expected);
        assert_valid_record(&schema, part, "a part");
    }
    assert_eq!(event_ids.len(), total + 1);

    // A part is closed only when the next entry does not fit.
    for (part, next) in parts.iter().zip(&parts[1..]) {
        let next_entry = json(&next["authorizations"][0]).len();
        let next_entity = json(&next["entities"][0]).len();
        let longest_split = json(&SplitRecord::longest(EventId::at(
            chrono::Utc::now().into(),
        )));
        let slack = longest_split.len() - json(&part["split"]).len() + 4;
        assert!(json(part).len() + next_entry + next_entity + slack > MAX_RECORD_BYTES);
    }

    let joined: Vec<&Value> = parts
        .iter()
        .flat_map(|part| list(part, "authorizations"))
        .collect();
    let written: Vec<Value> = event
        .authorizations
        .iter()
        .map(|entry| {
            serde_json::to_value(assemble::decision(entry, &Enrichment::default()))
                .expect("an entry serializes")
        })
        .collect();
    assert_eq!(joined, written.iter().collect::<Vec<_>>());
}

/// A client chooses its request id, and each part repeats it.
#[test]
fn a_thousand_checks_with_a_long_request_id_stay_within_the_limit() {
    let entities: Vec<_> = (0..1000).map(|id| table(&format!("table-{id}"))).collect();
    let entries = entities
        .iter()
        .enumerate()
        .map(|(id, entity)| check(id, entity.clone(), 20))
        .collect();
    let mut event = batch_check(entities, entries);
    let request_id = "r".repeat(MAX_REQUEST_ID_BYTES);
    let mut metadata = RequestMetadata::new_unauthenticated();
    metadata.with_request_id(request_id.as_str());
    event.request_metadata = Arc::new(metadata);
    let parts = records(&event);

    assert!(parts.len() > 1);
    let ids: Vec<_> = parts.iter().flat_map(check_ids).collect();
    let expected: Vec<_> = (0..1000).map(|id: usize| id.to_string()).collect();
    assert_eq!(ids, expected);
    for part in &parts {
        assert!(json(part).len() <= MAX_RECORD_BYTES);
        assert_eq!(part["request_id"], *request_id);
    }
}

/// No entry is cut: a long one is in a part of its own, which is over the limit.
#[test]
fn an_entry_over_the_limit_is_in_a_part_of_its_own() {
    let parts = records(&batch_check(
        vec![table("a"), table("b"), table("c")],
        vec![
            check(0, table("a"), 10),
            check(1, table("b"), 9000),
            check(2, table("c"), 10),
        ],
    ));

    let ids: Vec<_> = parts.iter().map(check_ids).collect();
    assert_eq!(ids, [["0"], ["1"], ["2"]]);
    assert!(json(&parts[1]).len() > MAX_LINE_BYTES);
}

#[test]
fn a_record_with_one_entry_is_never_split() {
    let records = records(&batch_check(
        vec![table("a")],
        vec![check(0, table("a"), 9000)],
    ));

    assert_eq!(records.len(), 1);
    assert_eq!(records[0].get("split"), None);
}

/// An entity is in each part with an entry about it, once. One without an entry is in the
/// first part.
#[test]
fn a_part_names_the_entities_of_its_entries() {
    let parts = records(&batch_check(
        vec![
            table("a"),
            table("b"),
            table("a"),
            table("a"),
            table("no-entry"),
        ],
        vec![
            check(0, table("a"), 3000),
            check(1, table("b"), 3000),
            check(2, table("a"), 3000),
            check(3, table("a"), 3000),
        ],
    ));

    let ids: Vec<_> = parts.iter().map(check_ids).collect();
    assert_eq!(ids, [["0", "1"], ["2", "3"]]);
    let tables: Vec<_> = parts.iter().map(table_ids).collect();
    assert_eq!(tables, [vec!["a", "b", "no-entry"], vec!["a"]]);
}

/// The actions of `part`, as JSON.
fn actions_of(part: &Value) -> Vec<Value> {
    list(part, "actions").to_vec()
}

/// A search for a requested action finds every part, also one whose entries are about others.
#[test]
fn every_part_repeats_a_short_list_of_actions_in_full() {
    let drop = CatalogTableAction::Drop {
        purge: false,
        force: false,
    }
    .action_descriptor();
    let required = Authorization {
        purpose: AuthorizationPurpose::Required,
        ..check(2, table("a"), 6000)
    };
    let mut event = batch_check(
        vec![table("a")],
        vec![
            Authorization {
                action: drop.clone(),
                ..check(0, table("a"), 6000)
            },
            Authorization {
                action: CatalogTableAction::Undrop.action_descriptor(),
                ..check(1, table("a"), 6000)
            },
            required,
        ],
    );
    event.actions = Arc::new(vec![drop, CatalogTableAction::Undrop.action_descriptor()]);
    let parts = records(&event);

    let all = vec![
        json!({"action_name": "drop", "purge": false, "force": false}),
        json!({"action_name": "undrop"}),
    ];
    let actions: Vec<_> = parts.iter().map(actions_of).collect();
    assert_eq!(actions, [all.clone(), all.clone(), all]);
}

/// A long list is in full only where an entry is about it. The other names are there once each.
#[test]
fn a_part_names_the_other_actions_of_a_long_list() {
    let create = |name: &str| {
        CatalogNamespaceAction::CreateTable {
            name: Some(name.to_string()),
            table_id: None,
            properties: Arc::default(),
        }
        .action_descriptor()
    };
    let (first, second) = (create(&"a".repeat(600)), create(&"b".repeat(600)));
    let undrop = CatalogTableAction::Undrop.action_descriptor();
    let about = |id, action: &ActionDescriptor| Authorization {
        action: action.clone(),
        ..check(id, table("a"), 6000)
    };
    let mut event = batch_check(vec![table("a")], vec![about(0, &first), about(1, &undrop)]);
    event.actions = Arc::new(vec![first.clone(), second, undrop.clone()]);
    let parts = records(&event);

    let name = |name: &str| json!({"action_name": name});
    let in_full = serde_json::to_value(assemble::action(&first, &Enrichment::default()))
        .expect("an action serializes");
    let actions: Vec<_> = parts.iter().map(actions_of).collect();
    assert_eq!(
        actions,
        [
            vec![in_full, name("undrop")],
            vec![name("undrop"), name("create_table")],
        ]
    );
}

/// Many copies of one entity make a record long that fits in one part once each is named once:
/// it needs no `split`.
#[test]
fn a_record_that_fits_in_one_part_is_not_split() {
    let records = records(&batch_check(
        vec![table(&"t".repeat(500)); 20],
        vec![
            check(0, table(&"t".repeat(500)), 10),
            check(1, table(&"t".repeat(500)), 10),
        ],
    ));

    assert_eq!(records.len(), 1);
    assert_eq!(records[0].get("split"), None);
    assert_eq!(check_ids(&records[0]), ["0", "1"]);
    assert_eq!(table_ids(&records[0]), ["t".repeat(500)]);
}

/// Every part repeats the fields besides the lists. When those take more than half of a line, a
/// split would mostly write copies.
#[test]
fn a_record_whose_repeated_fields_fill_half_a_line_is_whole() {
    let event = batch_check(
        vec![table("a"), table("b")],
        vec![check(0, table("a"), 5000), check(1, table("b"), 5000)],
    );
    let reason = "r".repeat(MAX_RECORD_BYTES / 2);
    let mut record = assemble::authorization_succeeded(&event, &Enrichment::default());
    record.break_glass = Some(&reason);
    let records = into_parts(record);

    assert_eq!(records.len(), 1);
    assert!(records[0].get("split").is_none());
}

/// A sink that keeps every record it is handed.
#[derive(Debug, Default)]
struct KeepingSink(std::sync::Mutex<Vec<Value>>);

impl AuditSink for KeepingSink {
    fn name(&self) -> &'static str {
        "keeping"
    }

    fn deliver(&self, delivery: &AuditDelivery) {
        let record = serde_json::to_value(delivery.fields().as_ref()).expect("a record serializes");
        self.0.lock().expect("sink poisoned").push(record);
    }
}

/// The log and every other sink get the same parts, and a part's line keeps to the limit.
#[test]
fn every_sink_gets_the_same_parts() {
    let sink = Arc::new(KeepingSink::default());
    let sinks: Vec<ArcAuditSink> = vec![Arc::new(LogSink), sink.clone()];
    let listener = AuditEventListener::new().with_dispatch(AuditDispatch::new(sinks));
    let entries = (0..5).map(|id| check(id, table("a"), 3000)).collect();

    let logs = CapturedLogs::install();
    futures::executor::block_on(
        listener.authorization_succeeded(batch_check(vec![table("a")], entries)),
    )
    .expect("a sink does not fail");

    let text = logs.text();
    assert!(text.lines().all(|line| line.len() <= MAX_LINE_BYTES));
    let lines: Vec<Value> = text
        .lines()
        .map(|line| contract_fields(serde_json::from_str(line).expect("JSON")))
        .collect();
    assert_eq!(lines.len(), 3);
    assert_eq!(lines, *sink.0.lock().expect("sink poisoned"));
}
