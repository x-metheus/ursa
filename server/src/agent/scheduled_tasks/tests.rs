use chrono::{DateTime, Utc};
use serde_json::json;

use super::{Outcome, TaskType, store::Store, tools::Request};

fn time(value: &str) -> DateTime<Utc> {
    value.parse().unwrap()
}

fn request(store: &mut Store, now: DateTime<Utc>, request: serde_json::Value) -> serde_json::Value {
    store
        .manage(serde_json::from_value(request).unwrap(), now, None)
        .unwrap()
}

#[test]
fn persisted_revision_fences_raced_edit_and_cancel() {
    let directory = tempfile::tempdir().unwrap();
    let now = time("2026-01-01T00:00:00Z");
    let due = time("2026-01-01T00:00:10Z");
    let mut store = Store::open(directory.path(), now).unwrap();
    request(
        &mut store,
        now,
        json!({"action":"create","instruction":"old","rule":{"kind":"delay","seconds":10}}),
    );
    let original = store.next().unwrap().unwrap();
    assert_eq!(original.at, due);
    assert!(store.claim(original, now).unwrap().is_none());
    request(
        &mut store,
        now,
        json!({"action":"edit","id":1,"instruction":"edited"}),
    );
    assert!(store.claim(original, due).unwrap().is_none());
    let edited = store.next().unwrap().unwrap();
    assert_eq!(edited.at, due);
    request(&mut store, now, json!({"action":"cancel","id":1}));
    assert!(store.claim(edited, due).unwrap().is_none());
    drop(store);
    let mut store = Store::open(directory.path(), due).unwrap();
    assert!(store.next().unwrap().is_none());
    assert!(store.claim(edited, due).unwrap().is_none());
    let results = request(&mut store, due, json!({"action":"results","id":1}));
    assert_eq!(results, json!([]));
}

#[test]
fn recovery_skips_missed_dates_preserves_future_and_never_replays_a_claim() {
    let directory = tempfile::tempdir().unwrap();
    let now = time("2026-03-07T11:00:00Z");
    let mut store = Store::open(directory.path(), now).unwrap();
    for rule in [
        json!({"kind":"delay","seconds":30}),
        json!({"kind":"interval","seconds":1800}),
        json!({"kind":"local_daily","hour":7,"minute":0,"timezone":"America/New_York"}),
        json!({"kind":"delay","seconds":172800}),
        json!({"kind":"delay","seconds":60}),
    ] {
        request(
            &mut store,
            now,
            json!({"action":"create","instruction":"read fixture","rule":rule}),
        );
    }
    let first = store.next().unwrap().unwrap();
    let claimed = store.claim(first, first.at).unwrap().unwrap();
    assert_eq!(claimed.task_type, TaskType::RecordOnly);
    assert!(store.claim(first, first.at).unwrap().is_none());
    assert!(Store::open(directory.path(), first.at).is_err());
    drop(store);

    // US clocks spring forward that weekend. This restart is before the next 07:00 local.
    let restart = time("2026-03-08T10:45:00Z");
    let mut store = Store::open(directory.path(), restart).unwrap();
    let tasks = request(&mut store, restart, json!({"action":"list"}));
    assert!(tasks[0]["next_due"].is_null());
    assert_eq!(tasks[1]["next_due"], "2026-03-08T11:00:00Z");
    assert_eq!(tasks[2]["next_due"], "2026-03-08T11:00:00Z");
    assert_eq!(tasks[3]["next_due"], "2026-03-09T11:00:00Z");
    assert!(tasks[4]["next_due"].is_null());
    assert_eq!(tasks[4]["state"], "skipped");
    let unknown = request(&mut store, restart, json!({"action":"results","id":1}));
    assert_eq!(unknown[0]["id"], claimed.id);
    assert_eq!(unknown[0]["outcome"]["status"], "unknown");
    let next = store.next().unwrap().unwrap();
    let run = store.claim(next, next.at).unwrap().unwrap();
    let outcome = Outcome::Succeeded {
        summary: "verified".into(),
    };
    let event = store.finish(&run, &outcome, next.at).unwrap().unwrap();
    assert_eq!(event.id, run.id);
    assert!(store.finish(&run, &outcome, next.at).unwrap().is_none());
    assert_eq!(store.next().unwrap().unwrap().at, next.at); // The other task is also due.
    assert!(store.claim(next, next.at).unwrap().is_none());
}

#[test]
fn a_failed_write_cannot_advance_or_publish_an_occurrence() {
    let directory = tempfile::tempdir().unwrap();
    let now = time("2026-01-01T00:00:00Z");
    let mut store = Store::open(directory.path(), now).unwrap();
    request(
        &mut store,
        now,
        json!({"action":"create","instruction":"effect","rule":{"kind":"interval","seconds":10}}),
    );
    let trigger = store.next().unwrap().unwrap();
    let faults =
        rusqlite::Connection::open(directory.path().join("scheduled-tasks.sqlite3")).unwrap();
    faults.execute_batch("CREATE TRIGGER reject_claim BEFORE INSERT ON execution BEGIN SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
    assert!(store.claim(trigger, trigger.at).is_err());
    assert_eq!(store.next().unwrap(), Some(trigger));
    faults.execute_batch("DROP TRIGGER reject_claim;").unwrap();
    let claim = store.claim(trigger, trigger.at).unwrap().unwrap();

    faults.execute_batch("CREATE TRIGGER reject_result BEFORE UPDATE ON execution BEGIN SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
    let outcome = Outcome::Succeeded {
        summary: "verified".into(),
    };
    assert!(store.finish(&claim, &outcome, trigger.at).is_err());
    assert_eq!(
        request(&mut store, trigger.at, json!({"action":"results","id":1})),
        json!([])
    );
    faults.execute_batch("DROP TRIGGER reject_result;").unwrap();
    let result = store.finish(&claim, &outcome, trigger.at).unwrap().unwrap();
    assert_eq!(result.id, claim.id);
    assert_eq!(
        request(&mut store, trigger.at, json!({"action":"results","id":1})),
        json!([result])
    );
}

#[test]
fn record_only_tasks_and_executions_survive_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let now = time("2026-01-01T00:00:00Z");
    let mut store = Store::open(directory.path(), now).unwrap();
    request(
        &mut store,
        now,
        json!({"action":"create","instruction":"record","rule":{"kind":"interval","seconds":10}}),
    );
    let due = store.next().unwrap().unwrap();
    let claim = store.claim(due, due.at).unwrap().unwrap();
    let event = store
        .finish(
            &claim,
            &Outcome::Succeeded {
                summary: "saved".into(),
            },
            due.at,
        )
        .unwrap()
        .unwrap();
    drop(store);

    let mut store = Store::open(directory.path(), due.at).unwrap();
    assert_eq!(
        request(&mut store, due.at, json!({"action":"results","id":1})),
        json!([event])
    );
    let next = store.next().unwrap().unwrap();
    let claim = store.claim(next, next.at).unwrap().unwrap();
    assert_eq!(claim.task_type, TaskType::RecordOnly);
}

#[test]
fn an_incompatible_execution_schema_leaves_saved_executions_untouched() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("scheduled-tasks.sqlite3");
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch(
        r#"CREATE TABLE task (
               id INTEGER PRIMARY KEY,
               revision INTEGER NOT NULL DEFAULT 1,
               spec TEXT NOT NULL,
               next_due INTEGER,
               state TEXT NOT NULL
           );
           CREATE TABLE execution (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               task_id INTEGER NOT NULL REFERENCES task(id),
               revision INTEGER NOT NULL,
               scheduled_at INTEGER NOT NULL,
               task_type TEXT NOT NULL,
               completed_at INTEGER,
               outcome TEXT,
               UNIQUE(task_id, revision, scheduled_at)
           );
           INSERT INTO task (id, spec, next_due, state) VALUES (
               1,
               '{"instruction":"record","rule":{"kind":"interval","seconds":10},"task_type":"record_only"}',
               1767225620000,
               'scheduled'
           );
           INSERT INTO execution (task_id, revision, scheduled_at, task_type)
               VALUES (1, 1, 1767225610000, '"record_only"');"#,
    )
    .unwrap();
    drop(db);
    let before = std::fs::read(&path).unwrap();

    let error = Store::open(directory.path(), time("2026-01-01T00:01:00Z"))
        .err()
        .expect("startup should reject an incompatible Scheduled Execution schema");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(std::fs::read(path).unwrap(), before);
}

#[test]
fn local_daily_skips_gap_and_uses_first_fall_back_instant_once() {
    use super::Rule;
    let rule = |hour, minute| Rule::LocalDaily {
        hour,
        minute,
        timezone: Some("America/New_York".into()),
    };
    let before_gap = time("2026-03-08T00:00:00Z");
    assert_eq!(
        rule(2, 30).first_after(before_gap).unwrap(),
        time("2026-03-09T06:30:00Z")
    );
    let before_fold = time("2026-11-01T00:00:00Z");
    let first = rule(1, 30).first_after(before_fold).unwrap();
    assert_eq!(first, time("2026-11-01T05:30:00Z"));
    assert_eq!(
        rule(1, 30).first_after(first).unwrap(),
        time("2026-11-02T06:30:00Z")
    );
}

#[test]
fn invalid_changes_leave_the_original_due_in_place() {
    let directory = tempfile::tempdir().unwrap();
    let now = time("2026-01-01T00:00:00Z");
    let mut store = Store::open(directory.path(), now).unwrap();
    request(
        &mut store,
        now,
        json!({"action":"create","instruction":"read fixture","rule":{"kind":"delay","seconds":10}}),
    );
    let original = store.next().unwrap().unwrap();
    for rule in [
        json!({"kind":"interval","seconds":0}),
        json!({"kind":"local_daily","hour":24,"minute":0}),
        json!({"kind":"local_daily","hour":7,"minute":0,"timezone":"Invalid/Zone"}),
    ] {
        let change: Request =
            serde_json::from_value(json!({"action":"edit","id":1,"rule":rule})).unwrap();
        assert!(store.manage(change, now, None).is_err());
        assert_eq!(store.next().unwrap(), Some(original));
    }
}
