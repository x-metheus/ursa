//! Stable history identity for the current SQLite format.

use super::{Connection, invalid, meta, params, sql, text_body, write_meta};
use std::io;

const MARKER: &str = "history_upgrade";

pub(super) fn check_marker(conn: &Connection) -> io::Result<()> {
    if let Some(value) = meta(conn, MARKER)?
        && value != 1
    {
        return Err(invalid("unsupported message history format"));
    }
    Ok(())
}

pub(super) fn identity(conn: &Connection) -> io::Result<(String, String)> {
    if meta(conn, MARKER)? != Some(1) {
        return Err(invalid("message history identity is missing"));
    }
    let thread = text_body(conn, "history_thread")?
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid("message history thread identity is missing"))?;
    let resource = text_body(conn, "history_resource")?
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid("message history resource identity is missing"))?;
    Ok((thread, resource))
}

pub(super) fn initialize(conn: &Connection) -> io::Result<Option<i64>> {
    check_marker(conn)?;
    if meta(conn, MARKER)? == Some(1) {
        identity(conn)?;
        if !super::history::supports_history(conn)? {
            return Err(invalid("unsupported message history"));
        }
        return Ok(None);
    }
    let occupied: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sources UNION ALL SELECT 1 FROM segments UNION ALL SELECT 1 FROM observations UNION ALL SELECT 1 FROM texts UNION ALL SELECT 1 FROM meta)",
        [], |row| row.get(0),
    ).map_err(sql)?;
    if occupied {
        return Err(invalid(
            "unsupported SQLite memory format; existing data was preserved",
        ));
    }
    conn.execute(
        "INSERT INTO texts(name, body) VALUES ('history_thread', ?1), ('history_resource', ?2)",
        params!["ursa-thread", "ursa-resource"],
    )
    .map_err(sql)?;
    write_meta(conn, "commit_seq", 1)?;
    write_meta(conn, MARKER, 1)?;
    Ok(Some(1))
}
