//! Store contract: one directory, one authority, and commits that say what
//! they changed. These tests drive the store directly so a failure names the
//! row or transaction rather than a viewer of the session.

use super::*;
use crate::memory::{Document, MemorySegment, MemorySource, SourceState, TextCommit};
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
    (dir, store)
}

fn sqlite(store: &Store) -> &Sqlite {
    &store.0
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

/// Compare documents without depending on `HashSet` iteration order.
fn normalized(doc: &Document) -> serde_json::Value {
    let mut value = document_value(doc);
    if let Some(items) = value
        .get_mut("observed")
        .and_then(serde_json::Value::as_array_mut)
    {
        items.sort_by(|left, right| left.as_str().cmp(&right.as_str()));
    }
    value
}

#[test]
fn fresh_sqlite_creates_observation_text_and_range_tables() {
    let (dir, store) = open_sqlite("text-observation-schema");
    let conn = sqlite(&store).conn.lock().unwrap();
    let names: Vec<String> = conn.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('observation_text_blocks','observation_text_ranges') ORDER BY name")
        .unwrap().query_map([], |row| row.get(0)).unwrap().collect::<Result<_, _>>().unwrap();
    assert_eq!(
        names,
        vec!["observation_text_blocks", "observation_text_ranges"]
    );
    drop(conn);
    drop(store);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn pending_legacy_migration_state_is_refused_without_changing_sqlite() {
    let (dir, store) = open_sqlite("pending-state");
    drop(store);
    let path = dir.join(SQLITE_FILE);
    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "INSERT INTO texts(name,body) VALUES ('working_memory_migration', ?1)",
        [r#"{"phase":"prepared"}"#],
    )
    .unwrap();
    drop(conn);
    let before = fs::read(&path).unwrap();
    assert!(Store::open(&dir).is_err());
    assert_eq!(fs::read(path).unwrap(), before);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn pending_legacy_migration_directory_is_refused_without_shadow_store() {
    let dir = directory("pending-legacy");
    let pending = dir.join(".wm-migration-deadbeef");
    fs::create_dir(&pending).unwrap();
    fs::write(pending.join("profile"), b"preserved").unwrap();
    assert!(Store::open(&dir).is_err());
    assert_eq!(fs::read(pending.join("profile")).unwrap(), b"preserved");
    assert!(!dir.join(SQLITE_FILE).exists());
    fs::remove_dir_all(dir).unwrap();
}

#[cfg(unix)]
#[test]
fn dangling_legacy_json_symlink_is_refused_without_shadow_store() {
    use std::os::unix::fs::symlink;
    let dir = directory("dangling-json");
    let path = dir.join(JSON_FILE);
    symlink("missing-legacy-file", &path).unwrap();
    assert!(Store::open(&dir).is_err());
    assert_eq!(
        fs::read_link(&path).unwrap(),
        PathBuf::from("missing-legacy-file")
    );
    assert!(!dir.join(SQLITE_FILE).exists());
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn legacy_json_is_refused_without_creating_sqlite() {
    let dir = directory("json-preserved");
    let path = dir.join(JSON_FILE);
    let bytes = b"{\"legacy\":true}\n";
    fs::write(&path, bytes).unwrap();
    assert!(Store::open(&dir).is_err());
    assert_eq!(fs::read(path).unwrap(), bytes);
    assert!(!dir.join(SQLITE_FILE).exists());
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn legacy_profile_is_refused_without_creating_or_changing_authority() {
    let dir = directory("profile-preserved");
    let profile = dir.join(crate::TextTarget::Profile.name());
    let bytes = b"legacy profile bytes\n";
    fs::write(&profile, bytes).unwrap();
    assert!(Store::open(&dir).is_err());
    assert_eq!(fs::read(&profile).unwrap(), bytes);
    assert!(!dir.join(SQLITE_FILE).exists());
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn missing_current_index_is_refused_without_rebuilding_it() {
    let (dir, store) = open_sqlite("missing-index");
    drop(store);
    let path = dir.join(SQLITE_FILE);
    let conn = Connection::open(&path).unwrap();
    conn.execute("DROP INDEX sources_by_position", []).unwrap();
    drop(conn);
    let before = fs::read(&path).unwrap();
    assert!(Store::open(&dir).is_err());
    assert_eq!(fs::read(path).unwrap(), before);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn incomplete_current_schema_is_refused_without_creating_missing_tables() {
    let (dir, store) = open_sqlite("missing-table");
    drop(store);
    let path = dir.join(SQLITE_FILE);
    let conn = Connection::open(&path).unwrap();
    conn.execute("DROP TABLE observations", []).unwrap();
    drop(conn);
    let before = fs::read(&path).unwrap();
    assert!(Store::open(&dir).is_err());
    assert_eq!(fs::read(path).unwrap(), before);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn missing_current_working_memory_is_refused_without_reinitializing() {
    let (dir, store) = open_sqlite("missing-working-memory");
    store.initialize_working_memory().unwrap();
    drop(store);
    let path = dir.join(SQLITE_FILE);
    let conn = Connection::open(&path).unwrap();
    conn.execute("DELETE FROM texts WHERE name='working_memory'", [])
        .unwrap();
    drop(conn);
    let before = fs::read(&path).unwrap();
    assert!(Store::open(&dir).is_err());
    assert_eq!(fs::read(&path).unwrap(), before);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn unsupported_sqlite_is_refused_without_changing_its_bytes() {
    let (dir, store) = open_sqlite("unsupported-preserved");
    drop(store);
    let path = dir.join(SQLITE_FILE);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch("DELETE FROM meta WHERE key='history_upgrade'; DELETE FROM texts WHERE name IN ('history_thread', 'history_resource');").unwrap();
    drop(conn);
    let before = fs::read(&path).unwrap();
    assert!(
        Store::open(&dir).is_err(),
        "unsupported SQLite must be refused"
    );
    assert_eq!(fs::read(&path).unwrap(), before);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn fresh_directory_initializes_current_store() {
    let dir = directory("selection");
    let store = Store::open(&dir).expect("fresh directory opens");
    assert_eq!(store.path(), dir.join(SQLITE_FILE));
    assert_eq!(
        document_value(&store.load().unwrap().unwrap()),
        document_value(&Document::default())
    );
    assert_eq!(
        store.read_working_memory().unwrap().row.markdown,
        crate::memory::working_memory::DEFAULT_WORKING_MEMORY
    );
    drop(store);
    fs::remove_dir_all(dir).unwrap();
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
    doc.next_id = 4;
    let mut stored = Document::default();
    store
        .commit(&mut stored, doc.clone())
        .expect("first commit");

    let mut next = doc.clone();
    next.sources.retain(|source| source.id != "source-1");
    next.observed.remove("source-1");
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

    let error = match Store::open(&dir) {
        Ok(_) => panic!("corrupt store opened"),
        Err(error) => error,
    };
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

    let error = match Store::open(&dir) {
        Ok(_) => panic!("corrupt store opened"),
        Err(error) => error,
    };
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

    let error = match Store::open(&dir) {
        Ok(_) => panic!("corrupt store opened"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
    assert!(
        error
            .to_string()
            .contains("restore a valid memory store without deleting existing data"),
        "the operator is told to restore it: {error}"
    );
    assert_eq!(
        Connection::open(dir.join(SQLITE_FILE))
            .unwrap()
            .query_row("SELECT COUNT(*) FROM sources", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        1,
        "the refused rows are kept for recovery"
    );
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn startup_initializes_history_identity_before_exposing_store() {
    let (dir, store) = open_sqlite("startup-identity");
    assert_eq!(
        store.history_identity().unwrap(),
        ("ursa-thread".into(), "ursa-resource".into())
    );
    assert_eq!(
        document_value(&store.load().unwrap().unwrap()),
        document_value(&Document::default())
    );
    drop(store);
    let reopened = Store::open(&dir).unwrap();
    assert_eq!(
        reopened.history_identity().unwrap(),
        ("ursa-thread".into(), "ursa-resource".into())
    );
    assert_eq!(changes(&reopened), 0);
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn current_format_preserves_rich_document_and_recovers_pending_phases() {
    use crate::memory::MemoryStore;
    use std::sync::Arc;
    for phase in ["pending", "profile"] {
        let (dir, store) = open_sqlite("rich-recovery");
        let mut first = source("source-1", "保留来源");
        confirm(&mut first, segment(7, "确认的原文"));
        first.state = SourceState::Interrupted;
        first.job = Some("job-1".into());
        first.jobs.push("job-1".into());
        let mut second = source("source-2", "删除来源");
        second.state = SourceState::Interrupted;
        let doc = Document {
            sources: vec![first, second],
            next_id: 4,
            generation: 2,
            observed: ["source-1".into()].into(),
            coverage: [("source-2".into(), Coverage { heard: 1, reply: 0 })].into(),
            ..Document::default()
        };
        let mut current = Document::default();
        store.commit(&mut current, doc.clone()).unwrap();
        let initial = store.profile_snapshot().unwrap();
        store
            .replace_legacy_profile(initial.expected, "原档案", &[], || true)
            .unwrap();
        let profile = store.profile_snapshot().unwrap();
        let mut next = current.clone();
        if phase == "pending" {
            next.pending_forget = Some(serde_json::from_value(json!({"source_ids":["source-2"],"profile":"保留档案","expected_profile":"原档案"})).unwrap());
            let (_, graph) = store
                .derived_source_ids_with_snapshot(&["source-2".into()])
                .unwrap();
            store
                .commit_forget_intent_scoped(
                    &mut current,
                    next,
                    graph.unwrap(),
                    profile.expected,
                    &[],
                    || true,
                )
                .unwrap();
        } else {
            next.profile_commit = Some(TextCommit {
                origin: "原档案".into(),
                body: "保留档案".into(),
            });
            store
                .commit_profile_intent_scoped(&mut current, next, profile.expected, &[], || true)
                .unwrap();
        }
        assert_eq!(
            normalized(&store.load().unwrap().unwrap()),
            normalized(&current)
        );
        drop(store);
        let summarize = crate::Summarize::unmeasured(Arc::new(|_, _, _, _| {
            Box::pin(async {
                Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
            })
        }));
        let memory = MemoryStore::open(&dir, summarize, Arc::new(|| 9000)).unwrap();
        let recovered = memory.store.load().unwrap().unwrap();
        let conn = Connection::open(dir.join(SQLITE_FILE)).unwrap();
        let row: crate::memory::working_memory::WorkingMemoryRow =
            serde_json::from_str(&text_body(&conn, "working_memory").unwrap().unwrap()).unwrap();
        assert_eq!(row.legacy_profile().unwrap(), "保留档案");
        assert!(!dir.join(crate::TextTarget::Profile.name()).exists());
        drop(conn);
        assert!(recovered.profile_commit.is_none());
        assert!(recovered.pending_forget.is_none());
        assert_eq!(recovered.forget_recovery_marker, phase == "pending");
        assert!(
            recovered
                .sources
                .iter()
                .any(|source| source.id == "source-1" && source.heard == "保留来源")
        );
        assert_eq!(
            recovered
                .sources
                .iter()
                .any(|source| source.id == "source-2"),
            phase == "profile"
        );
        memory.quiesce().await;
        drop(memory);
        fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn startup_recovers_pending_forget_without_releasing_job_gate() {
    use crate::execution::ExecutionSlots;
    use crate::jobs::JobStore;
    use crate::memory::MemoryStore;
    use std::sync::Arc;
    let dir = directory("upgrade-job-gate");
    let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(|| 9000);
    let summarize = || {
        crate::Summarize::unmeasured(Arc::new(|_, _, _, _| {
            Box::pin(async {
                Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
            })
        }))
    };
    let memory = Arc::new(MemoryStore::open(&dir, summarize(), clock.clone()).unwrap());
    let jobs = Arc::new(JobStore::open(&dir, clock.clone(), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(jobs.clone());
    let deleted = memory
        .record_input("删除", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let survivor = memory
        .record_input("保留", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let conn = Connection::open(dir.join(SQLITE_FILE)).unwrap();
    conn.execute_batch("CREATE TRIGGER reject_deletion BEFORE DELETE ON sources BEGIN SELECT RAISE(ABORT, 'deletion blocked'); END;").unwrap();
    assert!(
        memory
            .call(json!({"action":"forget","source_ids":[deleted],"expected_profile":"","profile":""}), None)
            .await
            .unwrap_err()
            .contains("pending")
    );
    assert!(jobs.has_incomplete_forget());
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    conn.execute_batch("DROP TRIGGER reject_deletion;").unwrap();
    drop(conn);
    let recovered = Arc::new(MemoryStore::open(&dir, summarize(), clock.clone()).unwrap());
    let jobs = Arc::new(JobStore::open(&dir, clock, ExecutionSlots::new()).unwrap());
    recovered.attach_jobs(jobs.clone());
    let history = recovered
        .call(json!({"action":"history"}), None)
        .await
        .unwrap();
    assert_eq!(history["messages"].as_array().unwrap().len(), 1);
    assert_eq!(history["messages"][0]["source_id"], survivor);
    assert!(!history.to_string().contains("删除"));
    assert!(jobs.has_incomplete_forget());
    recovered.quiesce().await;
    drop(recovered);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}
