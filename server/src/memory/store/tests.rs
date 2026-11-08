//! Store contract: one directory, one authority, and commits that say what
//! they changed. These tests drive the store directly so a failure names the
//! row or transaction rather than a viewer of the session.

use super::*;
use crate::memory::{Document, MemorySegment, MemorySource, Observation, SourceState, TextCommit};
use serde_json::json;

fn directory(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "ursa-memory-store-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn source(id: &str, heard: &str) -> MemorySource {
    MemorySource {
        id: id.into(),
        at_ms: 1_000,
        heard: heard.into(),
        reply: String::new(),
        revision: 1,
        state: SourceState::InProgress,
        segments: Vec::new(),
        job: None,
        jobs: Vec::new(),
    }
}

fn segment(playback_id: u64, text: &str) -> MemorySegment {
    MemorySegment {
        playback_id: Some(playback_id),
        text: text.into(),
        at_ms: 2_000,
        jobs: Some(vec!["job-1".into()]),
        result_prefixes: Vec::new(),
    }
}

fn confirm(source: &mut MemorySource, segment: MemorySegment) {
    source.reply.push_str(&segment.text);
    source.segments.push(segment);
    source.revision += 1;
}

fn open_sqlite(name: &str) -> (PathBuf, Store) {
    let dir = directory(name);
    let store = Store::open(&dir).expect("sqlite store opens");
    assert!(
        matches!(store, Store::Sqlite(_)),
        "a fresh directory uses SQLite"
    );
    (dir, store)
}

fn sqlite(store: &Store) -> &Sqlite {
    match store {
        Store::Sqlite(sqlite) => sqlite,
        Store::Json(_) => panic!("expected the SQLite backend"),
    }
}

fn changes(store: &Store) -> i64 {
    i64::try_from(
        sqlite(store)
            .conn
            .lock()
            .expect("connection")
            .total_changes(),
    )
    .expect("change count")
}

fn rows(store: &Store, statement: &str) -> i64 {
    sqlite(store)
        .conn
        .lock()
        .expect("connection")
        .query_row(statement, [], |row| row.get(0))
        .expect("count")
}

fn document_value(doc: &Document) -> serde_json::Value {
    serde_json::to_value(doc).expect("document")
}

/// The refusal a store gives for a document it will not read back.
fn load_error(store: &Store) -> io::Error {
    match store.load() {
        Ok(_) => panic!("the store loaded a document it must refuse"),
        Err(error) => error,
    }
}

#[test]
fn a_fresh_directory_uses_sqlite_and_keeps_existing_json_on_json() {
    let dir = directory("selection");
    let sqlite_store = Store::open(&dir).expect("fresh directory opens");
    assert_eq!(sqlite_store.path(), dir.join(SQLITE_FILE));
    assert!(sqlite_store.load().expect("empty load").is_none());

    let json_dir = directory("selection-json");
    let mut doc = Document::default();
    doc.sources.push(source("source-1", "旧的原话"));
    doc.next_id = 2;
    fs::write(
        json_dir.join(JSON_FILE),
        serde_json::to_vec(&doc).expect("legacy document"),
    )
    .unwrap();
    let json_store = Store::open(&json_dir).expect("json directory opens");
    assert!(matches!(json_store, Store::Json(_)));
    assert_eq!(json_store.path(), json_dir.join(JSON_FILE));

    for dir in [dir, json_dir] {
        fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn a_directory_holding_both_stores_is_refused_without_changing_either() {
    let dir = directory("ambiguous");
    let legacy = serde_json::to_vec(&Document::default()).expect("legacy document");
    fs::write(dir.join(JSON_FILE), &legacy).unwrap();
    fs::write(dir.join(SQLITE_FILE), b"not touched").unwrap();

    let error = MatchError::of(Store::open(&dir));
    assert!(
        error.contains("both memory.json and memory.sqlite3 exist"),
        "{error}"
    );
    assert_eq!(fs::read(dir.join(JSON_FILE)).unwrap(), legacy);
    assert_eq!(fs::read(dir.join(SQLITE_FILE)).unwrap(), b"not touched");
    fs::remove_dir_all(dir).unwrap();
}

/// Small helper so one test can name the refusal without the store type.
struct MatchError;
impl MatchError {
    fn of(result: io::Result<Store>) -> String {
        match result {
            Ok(_) => panic!("the store opened an ambiguous directory"),
            Err(error) => error.to_string(),
        }
    }
}

#[test]
fn appending_a_confirmed_sentence_does_not_rewrite_history() {
    let (dir, store) = open_sqlite("append");
    let mut doc = Document::default();
    let mut original = source("source-1", &"山路的风吹过树林。".repeat(2_000));
    confirm(&mut original, segment(1, "第一句。"));
    doc.sources.push(original);
    doc.next_id = 2;
    let mut stored = Document::default();
    store
        .commit(&mut stored, doc.clone())
        .expect("first commit");

    sqlite(&store)
        .conn
        .lock()
        .expect("connection")
        .execute_batch(
            "CREATE TEMP TABLE rewritten (column_name TEXT);
             CREATE TEMP TRIGGER no_heard_rewrite AFTER UPDATE OF heard ON sources
             BEGIN INSERT INTO rewritten VALUES ('heard'); END;",
        )
        .expect("rewrite guard");
    let before = changes(&store);
    let mut next = doc.clone();
    confirm(&mut next.sources[0], segment(2, "第二句。"));
    store
        .commit(&mut stored, next.clone())
        .expect("append commit");

    assert_eq!(rows(&store, "SELECT COUNT(*) FROM rewritten"), 0);
    assert_eq!(rows(&store, "SELECT COUNT(*) FROM sources"), 1);
    assert_eq!(rows(&store, "SELECT COUNT(*) FROM segments"), 2);
    // One new segment plus the source's revision bookkeeping; the heard text
    // is a 4k-character column that must not be rewritten.
    assert!(
        changes(&store) - before <= 3,
        "an append rewrote {} rows",
        changes(&store) - before
    );
    drop(store);
    let reopened = Store::open(&dir).expect("reopen");
    let loaded = reopened.load().expect("load").expect("stored document");
    assert_eq!(document_value(&loaded), document_value(&next));
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn repeating_the_same_commit_changes_no_rows() {
    let (dir, store) = open_sqlite("duplicate");
    let mut doc = Document::default();
    doc.sources.push(source("source-1", "只保存一次"));
    doc.next_id = 2;
    let mut stored = Document::default();
    store
        .commit(&mut stored, doc.clone())
        .expect("first commit");
    let before = changes(&store);
    store
        .commit(&mut stored, doc.clone())
        .expect("duplicate commit");
    assert_eq!(
        changes(&store) - before,
        1,
        "a duplicate commit only advances its sequence"
    );
    let reopened = Store::open(&dir).expect("reopen");
    let loaded = reopened.load().expect("load").expect("stored document");
    assert_eq!(document_value(&loaded), document_value(&doc));
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_failed_transaction_leaves_the_previous_document() {
    let (dir, store) = open_sqlite("rollback");
    let mut doc = Document::default();
    doc.sources.push(source("source-1", "先保存的原话"));
    doc.next_id = 2;
    let mut stored = Document::default();
    store
        .commit(&mut stored, doc.clone())
        .expect("first commit");

    let mut next = doc.clone();
    next.sources.push(source("source-2", "这次不能落盘"));
    next.next_id = 3;
    store.set_before_commit(Some(std::sync::Arc::new(|_| {
        Err(io::Error::other("commit unavailable"))
    })));
    let failure = store.commit(&mut stored, next).expect_err("commit fails");
    store.set_before_commit(None);
    assert!(!failure.to_string().is_empty());
    assert_eq!(document_value(&stored), document_value(&doc));

    drop(store);
    let reopened = Store::open(&dir).expect("reopen");
    let loaded = reopened.load().expect("load").expect("stored document");
    assert_eq!(document_value(&loaded), document_value(&doc));
    assert_eq!(loaded.sources.len(), 1);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_visible_commit_waits_for_its_directory_sync() {
    let (dir, store) = open_sqlite("uncertain");
    let mut doc = Document::default();
    doc.sources
        .push(source("source-1", "已经写入但还没确认的段落"));
    doc.next_id = 2;
    let mut stored = Document::default();
    store.set_before_sync(Some(std::sync::Arc::new(|_| {
        Err(io::Error::other("directory sync unavailable"))
    })));
    let failure = store
        .commit(&mut stored, doc.clone())
        .expect_err("sync fails");
    assert!(!failure.to_string().is_empty());
    assert_eq!(document_value(&stored), document_value(&doc));
    assert!(store.has_pending(), "the visible commit awaits its sync");

    // The rows are visible to a reader even while their durability is open.
    let reopened = Store::open(&dir).expect("reopen");
    let visible = reopened.load().expect("load").expect("visible document");
    assert_eq!(visible.sources[0].heard, "已经写入但还没确认的段落");

    store.set_before_sync(None);
    store.retry().expect("sync retry succeeds");
    assert!(!store.has_pending());

    // The same store keeps working after the uncertain interval.
    let mut after = doc.clone();
    after.sources[0].state = SourceState::Completed;
    after.sources[0].revision += 1;
    store
        .commit(&mut stored, after.clone())
        .expect("later commit");
    drop(store);
    let reopened = Store::open(&dir).expect("reopen");
    let loaded = reopened.load().expect("load").expect("stored document");
    assert_eq!(document_value(&loaded), document_value(&after));
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_refused_commit_point_writes_nothing() {
    let (dir, store) = open_sqlite("guarded");
    let mut stored = Document::default();
    let mut next = Document::default();
    next.sources.push(source("source-1", "旧回合的输入"));
    next.next_id = 2;
    let saved = store
        .commit_guarded(&mut stored, next.clone(), || Ok(false))
        .expect("refusal is not an error");
    assert!(!saved, "the stale turn was refused");
    assert_eq!(
        document_value(&stored),
        document_value(&Document::default())
    );

    let saved = store
        .commit_guarded(&mut stored, next.clone(), || Ok(true))
        .expect("live turn commits");
    assert!(saved);
    drop(store);
    let reopened = Store::open(&dir).expect("reopen");
    let loaded = reopened.load().expect("load").expect("stored document");
    assert_eq!(document_value(&loaded), document_value(&next));
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_restart_reads_back_fragments_provenance_and_prepared_generations() {
    let (dir, store) = open_sqlite("restart");
    let mut doc = Document::default();
    let mut first = source("source-1", "他问我明天的航班。");
    confirm(&mut first, segment(7, "我查到了。"));
    first.state = SourceState::Interrupted;
    first.revision += 1;
    first.jobs = vec!["job-1".into()];
    first.job = Some("job-1".into());
    let mut second = source("source-2", "其实改到后天。");
    confirm(&mut second, segment(8, "改到后天了。"));
    doc.sources.push(first);
    doc.sources.push(second);
    doc.next_id = 4;
    doc.generation = 2;
    doc.observed.insert("source-1".into());
    doc.coverage
        .insert("source-2".into(), Coverage { heard: 2, reply: 1 });
    doc.observations.push(Observation {
        id: "observation-3".into(),
        text: "用户先问明天航班，后改到后天。".into(),
        kind: "correction".into(),
        source_ids: vec!["source-1".into(), "source-2".into()],
        at_ms: 2_500,
    });
    doc.archived.push(Observation {
        id: "observation-2".into(),
        text: "旧观察。".into(),
        kind: "fact".into(),
        source_ids: vec!["source-1".into()],
        at_ms: 1_500,
    });
    doc.reflection = "航班改期。".into();
    doc.profile_sources.insert("source-1".into());
    doc.profile_commit = Some(TextCommit {
        origin: "旧档案".into(),
        body: "新档案".into(),
    });
    doc.prepared = Some(
        serde_json::from_value(json!({
            "epoch": 2,
            "ranges": [{
                "source_id": "source-2",
                "revision": 2,
                "before": {"heard": 2, "reply": 1},
                "after": {"heard": 7, "reply": 5},
            }],
            "observations": [{
                "text": "改到后天。",
                "kind": "fact",
                "source_ids": ["source-2"],
            }],
            "profile": null,
        }))
        .expect("prepared batch"),
    );
    doc.prepared_reflection = Some(
        serde_json::from_value(json!({
            "epoch": 2,
            "covered": ["observation-3"],
            "observations": [{
                "text": "航班改到后天。",
                "kind": "fact",
                "source_ids": ["source-1", "source-2"],
            }],
            "reflection": "航班改到后天。",
        }))
        .expect("prepared reflection"),
    );
    doc.reflection_attempt = Some(
        serde_json::from_value(json!({
            "covered": ["observation-3"],
            "attempts": 1,
        }))
        .expect("reflection attempt"),
    );
    doc.pending_forget = Some(
        serde_json::from_value(json!({
            "source_ids": ["source-2"],
            "profile": null,
            "expected_profile": "旧档案",
        }))
        .expect("pending forget"),
    );

    let mut stored = Document::default();
    store
        .commit(&mut stored, doc.clone())
        .expect("first commit");
    drop(store);

    let reopened = Store::open(&dir).expect("reopen");
    let loaded = reopened.load().expect("load").expect("stored document");
    assert_eq!(document_value(&loaded), document_value(&doc));
    assert_eq!(loaded.sources[0].segments[0].playback_id, Some(7));
    assert_eq!(
        loaded.sources[0].segments[0].jobs,
        Some(vec!["job-1".into()])
    );
    assert_eq!(
        loaded.observed.iter().cloned().collect::<Vec<_>>(),
        ["source-1"]
    );
    // Nothing a stored candidate names became active on reopen.
    assert_eq!(loaded.observations.len(), 1);
    assert_eq!(
        loaded
            .coverage
            .get("source-2")
            .copied()
            .unwrap_or_default()
            .heard,
        2
    );
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn forgetting_removes_sources_segments_and_provenance() {
    let (dir, store) = open_sqlite("forget");
    let mut doc = Document::default();
    let mut first = source("source-1", "需要遗忘的原话");
    confirm(&mut first, segment(1, "已确认的应答"));
    let mut second = source("source-2", "保留的原话");
    confirm(&mut second, segment(2, "保留的应答"));
    doc.sources.push(first);
    doc.sources.push(second);
    doc.observed.insert("source-1".into());
    doc.observed.insert("source-2".into());
    doc.observations.push(Observation {
        id: "observation-3".into(),
        text: "两条一起。".into(),
        kind: "fact".into(),
        source_ids: vec!["source-1".into(), "source-2".into()],
        at_ms: 2_000,
    });
    doc.profile_sources.insert("source-1".into());
    doc.next_id = 4;
    let mut stored = Document::default();
    store
        .commit(&mut stored, doc.clone())
        .expect("first commit");

    let mut next = doc.clone();
    next.sources.retain(|source| source.id != "source-1");
    next.observations.clear();
    next.observed.remove("source-1");
    next.profile_sources.remove("source-1");
    next.generation += 1;
    next.forget_recovery_marker = true;
    store
        .commit(&mut stored, next.clone())
        .expect("forget commit");

    for statement in [
        "SELECT COUNT(*) FROM sources",
        "SELECT COUNT(*) FROM segments",
        "SELECT COUNT(*) FROM observed",
        "SELECT COUNT(*) FROM observation_sources",
        "SELECT COUNT(*) FROM observations",
        "SELECT COUNT(*) FROM profile_sources",
    ] {
        assert_eq!(
            rows(&store, statement),
            match statement {
                "SELECT COUNT(*) FROM sources" => 1,
                "SELECT COUNT(*) FROM segments" => 1,
                "SELECT COUNT(*) FROM observed" => 1,
                "SELECT COUNT(*) FROM observation_sources" => 0,
                "SELECT COUNT(*) FROM observations" => 0,
                _ => 0,
            },
            "{statement}"
        );
    }
    drop(store);
    let reopened = Store::open(&dir).expect("reopen");
    let loaded = reopened.load().expect("load").expect("stored document");
    assert_eq!(document_value(&loaded), document_value(&next));
    assert_eq!(loaded.generation, doc.generation + 1);
    assert!(loaded.forget_recovery_marker);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn loading_reads_sources_page_by_page() {
    let (dir, store) = open_sqlite("pages");
    let mut doc = Document::default();
    for index in 1..=5 {
        doc.sources.push(source(
            &format!("source-{index}"),
            &format!("第 {index} 条"),
        ));
    }
    doc.next_id = 6;
    let mut stored = Document::default();
    store.commit(&mut stored, doc.clone()).expect("commit");

    let guard = sqlite(&store).conn.lock().expect("connection");
    let first = sources_page(&guard, 0, 2).expect("first page");
    let second = sources_page(&guard, 2, 2).expect("second page");
    let tail = sources_page(&guard, 4, 2).expect("tail page");
    assert!(sources_page(&guard, 5, 2).expect("past end").is_empty());
    drop(guard);
    let ids: Vec<_> = first
        .iter()
        .chain(second.iter())
        .chain(tail.iter())
        .map(|source| source.id.as_str())
        .collect();
    assert_eq!(
        ids,
        ["source-1", "source-2", "source-3", "source-4", "source-5"]
    );

    let loaded = store.load().expect("load").expect("stored document");
    assert_eq!(document_value(&loaded), document_value(&doc));
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn an_empty_store_reopens_before_its_first_source() {
    let (dir, store) = open_sqlite("empty");
    let mut stored = Document::default();
    store
        .commit(&mut stored, Document::default())
        .expect("the default document is stored");
    drop(store);
    let reopened = Store::open(&dir).expect("reopen");
    let loaded = reopened.load().expect("load").expect("stored document");
    assert_eq!(document_value(&loaded), document_value(&stored));
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn an_unverifiable_visible_commit_stops_later_writes() {
    let (dir, store) = open_sqlite("unverifiable");
    let mut stored = Document::default();
    store.set_before_sync(Some(std::sync::Arc::new(|_| {
        Err(io::Error::other("directory sync unavailable"))
    })));
    store
        .commit(&mut stored, Document::default())
        .expect_err("the sync fails");
    store.set_before_sync(None);
    // Another writer removed the visible evidence of that commit.
    sqlite(&store)
        .conn
        .lock()
        .expect("connection")
        .execute("UPDATE meta SET value = 0 WHERE key = 'commit_seq'", [])
        .expect("tamper");
    let error = store
        .retry()
        .expect_err("the visible commit is not verified");
    assert!(
        error.to_string().contains("could not be verified"),
        "{error}"
    );
    let mut next = Document::default();
    next.sources.push(source("source-1", "这次不能写入"));
    next.next_id = 2;
    let error = store
        .commit(&mut stored, next)
        .expect_err("a frozen store refuses writes");
    assert!(!error.to_string().is_empty());
    drop(store);
    // Reopening is the documented way back: the file itself is untouched.
    let reopened = Store::open(&dir).expect("reopen");
    let loaded = reopened.load().expect("load").expect("stored document");
    assert!(
        loaded.sources.is_empty(),
        "the refused write changed nothing"
    );
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_damaged_store_fails_without_replacing_it() {
    let dir = directory("damaged");
    let bytes = b"this is not a sqlite database".to_vec();
    fs::write(dir.join(SQLITE_FILE), &bytes).unwrap();
    let error = match Store::open(&dir) {
        Ok(store) => match store.load() {
            Ok(_) => panic!("a damaged store loaded"),
            Err(error) => error.to_string(),
        },
        Err(error) => error.to_string(),
    };
    assert!(!error.is_empty(), "a damaged store is reported");
    assert_eq!(fs::read(dir.join(SQLITE_FILE)).unwrap(), bytes);
    fs::remove_dir_all(dir).unwrap();
}

/// Rows this build cannot account for are refused, never read as an empty
/// store: a missing format marker beside stored 原话 is the shape a truncated or
/// foreign file would have.
#[test]
fn a_store_without_a_format_marker_keeps_its_rows() {
    let (dir, store) = open_sqlite("markerless");
    let mut stored = Document::default();
    let mut doc = Document::default();
    doc.sources.push(source("source-1", "标记丢失前的原话"));
    doc.next_id = 2;
    store.commit(&mut stored, doc).expect("first commit");
    sqlite(&store)
        .conn
        .lock()
        .expect("connection")
        .execute("DELETE FROM meta WHERE key = 'format'", [])
        .expect("strip the marker");
    drop(store);
    let bytes = fs::read(dir.join(SQLITE_FILE)).unwrap();

    let reopened = Store::open(&dir).expect("the file opens");
    let error = load_error(&reopened);
    assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
    assert!(
        error.to_string().contains("has no format marker"),
        "{error}"
    );
    assert!(
        error.to_string().contains("without deleting existing data"),
        "the operator is told to restore it: {error}"
    );
    assert_eq!(
        fs::read(dir.join(SQLITE_FILE)).unwrap(),
        bytes,
        "the refused store is left for recovery"
    );
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

/// A store written in another format is reported as such; it is neither
/// migrated nor overwritten by this build.
#[test]
fn a_store_written_in_another_format_is_refused_without_replacing_it() {
    let (dir, store) = open_sqlite("other-format");
    let mut stored = Document::default();
    let mut doc = Document::default();
    doc.sources.push(source("source-1", "别的格式写入的原话"));
    doc.next_id = 2;
    store.commit(&mut stored, doc).expect("first commit");
    sqlite(&store)
        .conn
        .lock()
        .expect("connection")
        .execute(
            "UPDATE meta SET value = ?1 WHERE key = 'format'",
            params![STORE_FORMAT + 1],
        )
        .expect("change the marker");
    drop(store);
    let bytes = fs::read(dir.join(SQLITE_FILE)).unwrap();

    let reopened = Store::open(&dir).expect("the file opens");
    let error = load_error(&reopened);
    assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
    assert!(
        error.to_string().contains(&format!(
            "unsupported memory.sqlite3 format {}",
            STORE_FORMAT + 1
        )),
        "{error}"
    );
    assert_eq!(
        fs::read(dir.join(SQLITE_FILE)).unwrap(),
        bytes,
        "the refused store is left for recovery"
    );
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

/// One source cannot be both fully observed and partially covered. A store that
/// says so is refused on open with the recovery instruction, and its rows stay
/// where the operator can inspect them.
#[test]
fn a_stored_document_that_contradicts_itself_is_refused_on_load() {
    let (dir, store) = open_sqlite("contradiction");
    let mut stored = Document::default();
    let mut doc = Document::default();
    doc.sources.push(source("source-1", "还没说完的原话"));
    doc.next_id = 2;
    doc.observed.insert("source-1".into());
    doc.coverage
        .insert("source-1".into(), Coverage { heard: 2, reply: 0 });
    // The store writes what the caller hands it; only loading validates. That
    // is how a build that produced this document left it behind.
    store.commit(&mut stored, doc).expect("write the rows");
    drop(store);

    let reopened = Store::open(&dir).expect("the file opens");
    let error = load_error(&reopened);
    assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
    assert!(
        error
            .to_string()
            .contains("restore a valid memory store without deleting existing data"),
        "the operator is told to restore it: {error}"
    );
    assert_eq!(
        rows(&reopened, "SELECT COUNT(*) FROM sources"),
        1,
        "the refused rows are kept for recovery"
    );
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

/// A directory that already holds `memory.json` keeps it, and both authorities
/// must hold the same document after the same 记忆 mutations.
#[test]
fn both_backends_keep_the_same_document_through_a_session() {
    let json_dir = directory("parity-json");
    fs::write(
        json_dir.join(JSON_FILE),
        serde_json::to_vec(&Document::default()).expect("empty document"),
    )
    .unwrap();
    let json = Store::open(&json_dir).expect("json store opens");
    assert!(matches!(json, Store::Json(_)));
    let (sqlite_dir, sqlite) = open_sqlite("parity-sqlite");

    let mut json_doc = Document::default();
    let mut sqlite_doc = Document::default();
    // The same mutations the memory layer commits: a source, its confirmed
    // 应答, its end, a second source, an activated 观察 batch, a 反思, and a
    // 遗忘 that removes the source it named.
    let steps: [&dyn Fn(&mut Document); 9] = [
        &|doc| {
            doc.next_id = 2;
            doc.sources.push(source("source-1", "他问我明天几点出发。"));
        },
        &|doc| confirm(&mut doc.sources[0], segment(1, "定在八点。")),
        &|doc| {
            doc.sources[0].state = SourceState::Completed;
            doc.sources[0].revision += 1;
        },
        &|doc| {
            doc.next_id = 3;
            doc.sources.push(source("source-2", "算了，改成九点。"));
        },
        &|doc| {
            doc.next_id = 4;
            doc.observed.insert("source-1".into());
            doc.observations.push(Observation {
                id: "observation-3".into(),
                text: "出发时间从八点改到九点。".into(),
                kind: "correction".into(),
                source_ids: vec!["source-1".into(), "source-2".into()],
                at_ms: 2_500,
            });
        },
        &|doc| {
            doc.archived.append(&mut doc.observations);
            doc.next_id = 5;
            doc.observations.push(Observation {
                id: "observation-4".into(),
                text: "约好九点出发。".into(),
                kind: "fact".into(),
                source_ids: vec!["source-1".into(), "source-2".into()],
                at_ms: 3_000,
            });
            doc.reflection = "约好九点出发。".into();
        },
        &|doc| {
            doc.prepared = Some(
                serde_json::from_value(json!({
                    "epoch": 0,
                    "ranges": [{
                        "source_id": "source-2",
                        "revision": 1,
                        "before": {"heard": 0, "reply": 0},
                        "after": {"heard": 8, "reply": 0},
                    }],
                    "observations": [{
                        "text": "改成九点。",
                        "kind": "fact",
                        "source_ids": ["source-2"],
                    }],
                    "profile": null,
                }))
                .expect("prepared batch"),
            );
            doc.profile_commit = Some(TextCommit {
                origin: "旧档案".into(),
                body: "新档案".into(),
            });
            doc.profile_sources.insert("source-1".into());
        },
        &|doc| {
            doc.prepared = None;
            doc.profile_commit = None;
        },
        &|doc| {
            doc.generation += 1;
            doc.forget_recovery_marker = true;
            doc.sources.retain(|source| source.id != "source-2");
            doc.observations.clear();
            doc.archived.clear();
            doc.profile_sources.retain(|id| id != "source-2");
        },
    ];

    for (index, step) in steps.iter().enumerate() {
        for (store, doc) in [(&json, &mut json_doc), (&sqlite, &mut sqlite_doc)] {
            let mut next = doc.clone();
            step(&mut next);
            store
                .commit(doc, next)
                .unwrap_or_else(|error| panic!("step {index} commit: {error}"));
        }
        let json_loaded = json.load().expect("json load").expect("json document");
        let sqlite_loaded = sqlite
            .load()
            .expect("sqlite load")
            .expect("sqlite document");
        assert_eq!(
            normalized(&json_loaded),
            normalized(&sqlite_loaded),
            "step {index}: the two authorities disagree"
        );
        assert_eq!(
            normalized(&json_loaded),
            normalized(&json_doc),
            "step {index}: the JSON store lost part of the document"
        );
        assert_eq!(
            normalized(&sqlite_loaded),
            normalized(&sqlite_doc),
            "step {index}: the SQLite rows lost part of the document"
        );
    }

    drop(json);
    drop(sqlite);
    let reloaded_json = Store::open(&json_dir)
        .expect("json reopen")
        .load()
        .expect("json load")
        .expect("json document");
    let reloaded_sqlite = Store::open(&sqlite_dir)
        .expect("sqlite reopen")
        .load()
        .expect("sqlite load")
        .expect("sqlite document");
    assert_eq!(
        normalized(&reloaded_json),
        normalized(&reloaded_sqlite),
        "a reopened directory holds one document, whichever backend it uses"
    );
    assert_eq!(reloaded_sqlite.sources.len(), 1);
    assert_eq!(reloaded_sqlite.generation, 1);
    fs::remove_dir_all(json_dir).unwrap();
    fs::remove_dir_all(sqlite_dir).unwrap();
}

/// What a stored document says, with the two identity sets in a stable order so
/// two backends can be compared without depending on hash iteration.
fn normalized(doc: &Document) -> serde_json::Value {
    let mut value = document_value(doc);
    for key in ["observed", "profile_sources"] {
        if let Some(items) = value.get_mut(key).and_then(serde_json::Value::as_array_mut) {
            items.sort_by(|left, right| left.as_str().cmp(&right.as_str()));
        }
    }
    value
}
