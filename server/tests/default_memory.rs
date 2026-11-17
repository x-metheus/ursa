//! The public default binding must select the current memory combination:
//! MessageHistory, the nine-field Markdown Working Memory and thread OM.

use std::sync::Arc;

use server::{CompletionStream, SessionDoubles, Summarize, sync1, sync3, sync4};

fn doubles() -> SessionDoubles {
    SessionDoubles {
        transcribe: sync1(|_| Ok(String::new())),
        complete: Arc::new(|_, _| Box::pin(futures::stream::empty()) as CompletionStream),
        synthesize: sync3(|_, _, _| Ok(Vec::new())),
        summarize: Summarize::unmeasured(sync4(|_, _, _, _| Ok("{}".into()))),
    }
}

#[tokio::test]
async fn default_bind_initializes_the_current_memory_combination() {
    let dir = std::env::temp_dir().join(format!(
        "ursa-default-memory-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let bound = server::bind(doubles(), &dir, "127.0.0.1:0")
        .await
        .expect("default bind");
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let marker: i64 = conn
        .query_row(
            "SELECT value FROM meta WHERE key='text_observation_format'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        marker, 1,
        "the public default bind must initialize the text observation format"
    );
    let history: i64 = conn
        .query_row(
            "SELECT value FROM meta WHERE key='history_upgrade'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        history, 1,
        "the public default bind must initialize history"
    );
    let working: String = conn
        .query_row(
            "SELECT body FROM texts WHERE name='working_memory'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    for field in [
        "First Name",
        "Last Name",
        "Location",
        "Occupation",
        "Interests",
        "Goals",
        "Events",
        "Facts",
        "Projects",
    ] {
        assert!(
            working.contains(&format!("- **{field}**:")),
            "the public default bind must initialize the nine-field Working Memory; missing {field}"
        );
    }
    let legacy: i64 = conn
        .query_row("SELECT COUNT(*) FROM observations", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        legacy, 0,
        "the default binding must not write legacy observation rows"
    );
    drop(conn);
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}
