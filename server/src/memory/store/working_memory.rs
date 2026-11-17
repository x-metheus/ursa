//! Independent Working Memory row; ordinary Document commits never touch it.
use super::*;
use crate::memory::working_memory::{
    CheckedProfileSnapshot, DEFAULT_WORKING_MEMORY, LegacyProfileSnapshot, ProfileIntentError,
    ProfileToken, WorkingMemoryError as Error, WorkingMemoryExpectation, WorkingMemoryRow,
    WorkingMemorySnapshot,
};

const KEY: &str = "working_memory";
const MARKER: &str = "working_memory_format";
const PROFILE_INTENT: &str = "working_memory_profile_intent";

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum IntentKind {
    Profile,
    Forget,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileIntentBinding {
    expected: WorkingMemoryExpectation,
    kind: IntentKind,
    intent_hash: String,
    profile_hash: Option<String>,
    source_ids: Vec<String>,
}

/// Optional scope a commit is checked against: the 档案 resource it targets and
/// the message-graph snapshot the caller observed.
#[derive(Clone, Copy, Default)]
struct CommitScope<'a> {
    resource: Option<&'a str>,
    graph_snapshot: Option<u64>,
}

fn digest<T: serde::Serialize>(value: &T) -> Result<String, Error> {
    let bytes = serde_json::to_vec(value).map_err(|_| Error::Corrupt)?;
    Ok(blake3::hash(&bytes).to_hex().to_string())
}
fn intent_binding(conn: &Connection) -> Result<Option<ProfileIntentBinding>, Error> {
    let body = text_body(conn, PROFILE_INTENT).map_err(|_| Error::Persistence)?;
    let Some(body) = body else {
        return Ok(None);
    };
    let binding: ProfileIntentBinding = serde_json::from_str(&body).map_err(|_| Error::Corrupt)?;
    let hash_valid = |s: &str| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit());
    if binding.expected.version == 0
        || !hash_valid(&binding.intent_hash)
        || binding
            .profile_hash
            .as_ref()
            .is_some_and(|s| !hash_valid(s))
        || matches!(binding.kind, IntentKind::Profile)
            && binding.profile_hash.as_ref() != Some(&binding.intent_hash)
        || binding
            .source_ids
            .iter()
            .enumerate()
            .any(|(i, id)| id.is_empty() || binding.source_ids[..i].contains(id))
    {
        return Err(Error::Corrupt);
    }
    Ok(Some(binding))
}
fn before(error: impl std::fmt::Display) -> WriteFailure {
    WriteFailure::new(SavePhase::BeforeRename, invalid(error), false)
}
fn source_refs(conn: &Connection, ids: &[String]) -> Result<Vec<String>, Error> {
    let mut unique = Vec::new();
    for id in ids {
        let exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sources WHERE id=?1)",
                [id],
                |r| r.get(0),
            )
            .map_err(|_| Error::Persistence)?;
        if !exists {
            return Err(Error::MissingSource);
        }
        if !unique.contains(id) {
            unique.push(id.clone());
        }
    }
    Ok(unique)
}
fn pending_details(
    pending: &super::super::forget::PendingForget,
) -> Result<(String, Option<String>, Vec<String>), Error> {
    let value = serde_json::to_value(pending).map_err(|_| Error::Corrupt)?;
    let origin = value
        .get("expected_profile")
        .and_then(|v| v.as_str())
        .ok_or(Error::Corrupt)?
        .to_owned();
    let body = match value.get("profile") {
        Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(s)) => Some(s.clone()),
        _ => return Err(Error::Corrupt),
    };
    let ids = value
        .get("source_ids")
        .and_then(|v| v.as_array())
        .ok_or(Error::Corrupt)?
        .iter()
        .map(|v| v.as_str().map(str::to_owned).ok_or(Error::Corrupt))
        .collect::<Result<Vec<_>, _>>()?;
    Ok((origin, body, ids))
}
fn profile_digest(origin: String, body: String) -> Result<String, Error> {
    digest(&super::super::TextCommit { origin, body })
}

// An ordinary document commit may advance an authorized forget, but cannot
// alter or discard its profile intent independently of the bound token.
pub(super) fn validate_intent_transition(
    conn: &Connection,
    current: &Document,
    next: &Document,
) -> io::Result<()> {
    let Some(binding) = intent_binding(conn).map_err(invalid)? else {
        return Ok(());
    };
    let stored_pending: Option<super::super::forget::PendingForget> =
        payload(conn, "pending_forget")?;
    let stored_profile: Option<super::super::TextCommit> = payload(conn, "profile_commit")?;
    let same = |a: &Option<String>, b: &Option<String>| a == b;
    let pending_hash =
        |v: &Option<super::super::forget::PendingForget>| -> io::Result<Option<String>> {
            v.as_ref().map(digest).transpose().map_err(invalid)
        };
    let profile_hash = |v: &Option<super::super::TextCommit>| -> io::Result<Option<String>> {
        v.as_ref().map(digest).transpose().map_err(invalid)
    };
    let pending = pending_hash(&stored_pending)?;
    let profile = profile_hash(&stored_profile)?;
    if !same(&pending, &pending_hash(&current.pending_forget)?)
        || !same(&profile, &profile_hash(&current.profile_commit)?)
    {
        return Err(invalid("profile intent document is stale"));
    }
    if binding
        .source_ids
        .iter()
        .any(|id| !next.sources.iter().any(|source| &source.id == id))
    {
        return Err(invalid("profile intent source is no longer present"));
    }
    if let Some(ref hash) = pending {
        if current.generation != binding.expected.epoch || current.forget_recovery_marker {
            return Err(invalid("profile forget epoch mismatch"));
        }
        if !matches!(binding.kind, IntentKind::Forget)
            || hash != &binding.intent_hash
            || profile.is_some()
        {
            return Err(invalid("profile forget binding mismatch"));
        }
        let (origin, body, _) = pending_details(
            stored_pending
                .as_ref()
                .ok_or_else(|| invalid("missing forget intent"))?,
        )
        .map_err(invalid)?;
        let expected_profile = body
            .map(|body| profile_digest(origin, body))
            .transpose()
            .map_err(invalid)?;
        if expected_profile != binding.profile_hash {
            return Err(invalid("profile forget replacement binding mismatch"));
        }
        if pending_hash(&next.pending_forget)? == pending
            && next.profile_commit.is_none()
            && next.generation == current.generation
            && !next.forget_recovery_marker
        {
            return Ok(());
        }
        if next.pending_forget.is_some()
            || next.generation
                != binding
                    .expected
                    .epoch
                    .checked_add(1)
                    .ok_or_else(|| invalid("epoch exhausted"))?
            || !next.forget_recovery_marker
            || profile_hash(&next.profile_commit)? != binding.profile_hash
        {
            return Err(invalid("profile forget transition mismatch"));
        }
        if let Some(markdown) = stored_pending.as_ref().and_then(|p| p.markdown.as_ref()) {
            let mut r = row(conn).map_err(invalid)?;
            let (_, resource) = identity::identity(conn).map_err(invalid)?;
            if r.version != binding.expected.version
                || r.markdown != markdown.expected
                || markdown.version != binding.expected.version
                || markdown.epoch != binding.expected.epoch
                || markdown.resource != resource
            {
                return Err(invalid("working memory forget snapshot is stale"));
            }
            r.version = r
                .version
                .checked_add(1)
                .ok_or_else(|| invalid("working memory version exhausted"))?;
            r.markdown = markdown.replacement.clone();
            r.legacy_facts = None;
            r.source_ids = binding.source_ids.clone();
            let encoded = serde_json::to_string(&r).map_err(invalid)?;
            conn.execute(
                "UPDATE texts SET body=?1 WHERE name=?2",
                params![encoded, KEY],
            )
            .map_err(sql)?;
        }
        if binding.profile_hash.is_none() {
            conn.execute("DELETE FROM texts WHERE name=?1", [PROFILE_INTENT])
                .map_err(sql)?;
        }
        return Ok(());
    }
    if next.generation != current.generation
        || next.forget_recovery_marker != current.forget_recovery_marker
    {
        return Err(invalid("profile intent epoch cannot change"));
    }
    if profile.is_none()
        || profile != binding.profile_hash
        || profile_hash(&next.profile_commit)? != profile
        || next.pending_forget.is_some()
    {
        return Err(invalid(
            "profile intent cannot be modified outside its recovery",
        ));
    }
    Ok(())
}

fn row(conn: &Connection) -> Result<WorkingMemoryRow, Error> {
    if meta(conn, MARKER).map_err(|_| Error::Persistence)? != Some(1) {
        return Err(Error::Corrupt);
    }
    let body = text_body(conn, KEY)
        .map_err(|_| Error::Persistence)?
        .ok_or(Error::Corrupt)?;
    let row: WorkingMemoryRow = serde_json::from_str(&body).map_err(|_| Error::Corrupt)?;
    if row.version == 0 {
        return Err(Error::Corrupt);
    }
    Ok(row)
}

fn snapshot(conn: &Connection, row: WorkingMemoryRow) -> Result<WorkingMemorySnapshot, Error> {
    // Intent rows can already be cleared while paired Job recovery still holds
    // the durable barrier. A current epoch alone does not authorize access.
    if meta(conn, "forget_recovery_marker")
        .map_err(|_| Error::Persistence)?
        .unwrap_or(0)
        != 0
    {
        return Err(Error::Conflict);
    }
    let epoch = counter(conn, "generation", 0).map_err(|_| Error::Corrupt)?;
    let (_, resource) = identity::identity(conn).map_err(|_| Error::Corrupt)?;
    Ok(WorkingMemorySnapshot {
        row,
        epoch,
        resource,
    })
}

fn legacy_guard(path: &Path, row: Option<&WorkingMemoryRow>) -> Result<(), Error> {
    match fs::symlink_metadata(path.with_file_name(crate::TextTarget::Profile.name())) {
        Ok(_) => {
            if row.is_some_and(|r| {
                r.markdown != DEFAULT_WORKING_MEMORY
                    || r.version != 1
                    || !r.source_ids.is_empty()
                    || r.legacy_facts.is_some()
            }) {
                Err(Error::Conflict)
            } else {
                Err(Error::LegacyUnsupported)
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(Error::Persistence),
    }
}

pub(super) fn check_current_format(conn: &Connection) -> Result<(), Error> {
    row(conn)?;
    Ok(())
}

pub(super) fn profile_intent_guard(conn: &Connection) -> io::Result<()> {
    if text_body(conn, PROFILE_INTENT)?.is_some() {
        return Err(invalid(
            "working memory profile intent recovery is incomplete",
        ));
    }
    Ok(())
}

/// Refuse a stored row the final format never writes. This is a generic
/// unsupported-state error, not an old-state recovery path: no marker content
/// is parsed and nothing is converted. The file is left byte-identical.
pub(super) fn migration_guard(conn: &Connection) -> Result<(), Error> {
    if text_body(conn, "working_memory_migration")
        .map_err(|_| Error::Persistence)?
        .is_some()
    {
        return Err(Error::Conflict);
    }
    Ok(())
}

impl Store {
    // Recovery must inspect the migration state even while its own durable
    // forget barrier prevents public snapshots.
    pub(crate) fn profile_uses_working_memory_for_recovery(&self) -> Result<bool, Error> {
        let db = &self.0;
        db.retry().map_err(|_| Error::Persistence)?;
        let conn = db.conn.lock().expect("memory sqlite");
        migration_guard(&conn)?;
        match (
            meta(&conn, MARKER).map_err(|_| Error::Persistence)?,
            text_body(&conn, KEY).map_err(|_| Error::Persistence)?,
        ) {
            (Some(1), Some(_)) => {
                row(&conn)?;
                Ok(true)
            }
            (None, None) => Ok(false),
            _ => Err(Error::Corrupt),
        }
    }

    pub(crate) fn checked_profile(&self) -> Result<CheckedProfileSnapshot, Error> {
        let db = &self.0;
        db.retry().map_err(|_| Error::Persistence)?;
        let mut conn = db.conn.lock().expect("memory sqlite");
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(|_| Error::Persistence)?;
        if meta(&tx, "forget_recovery_marker")
            .map_err(|_| Error::Persistence)?
            .unwrap_or(0)
            != 0
        {
            return Err(Error::Conflict);
        }
        migration_guard(&tx)?;
        for name in ["pending_forget", "profile_commit", PROFILE_INTENT] {
            if text_body(&tx, name)
                .map_err(|_| Error::Persistence)?
                .is_some()
            {
                return Err(Error::Conflict);
            }
        }
        let row = row(&tx)?;
        legacy_guard(&db.path, Some(&row))?;
        let current = snapshot(&tx, row)?;
        let text = current.row.legacy_profile()?.to_owned();
        let facts = current.row.legacy_facts.as_ref().ok_or(Error::Unmapped)?;
        let mut outside_facts = current.row.markdown.clone();
        outside_facts.replace_range(facts.container_start..facts.container_end, "");
        let facts_only = outside_facts == DEFAULT_WORKING_MEMORY;
        let pristine = current.row.markdown == DEFAULT_WORKING_MEMORY;
        db.sync().map_err(|_| Error::Persistence)?;
        Ok(CheckedProfileSnapshot {
            text,
            facts_only,
            pristine,
            source_ids: current.row.source_ids.clone(),
            token: ProfileToken {
                resource: current.resource,
                expected: WorkingMemoryExpectation {
                    version: current.row.version,
                    epoch: current.epoch,
                },
            },
        })
    }

    /// Test-only unscoped intent commit; production passes a checked token.
    #[cfg(test)]
    pub(crate) fn commit_profile_intent_scoped(
        &self,
        current: &mut Document,
        next: Document,
        expected: WorkingMemoryExpectation,
        source_ids: &[String],
        live: impl FnOnce() -> bool,
    ) -> Result<(), ProfileIntentError> {
        self.commit_scoped_intent(
            current,
            next,
            expected,
            CommitScope::default(),
            source_ids,
            live,
        )
    }

    pub(crate) fn commit_profile_token_scoped(
        &self,
        current: &mut Document,
        next: Document,
        token: &ProfileToken,
        source_ids: &[String],
        live: impl FnOnce() -> bool,
    ) -> Result<(), ProfileIntentError> {
        self.commit_scoped_intent(
            current,
            next,
            token.expected,
            CommitScope {
                resource: Some(&token.resource),
                ..CommitScope::default()
            },
            source_ids,
            live,
        )
    }

    pub(crate) fn commit_forget_token_scoped(
        &self,
        current: &mut Document,
        next: Document,
        graph_snapshot: u64,
        token: &ProfileToken,
        source_ids: &[String],
        live: impl FnOnce() -> bool,
    ) -> Result<(), ProfileIntentError> {
        self.commit_scoped_intent(
            current,
            next,
            token.expected,
            CommitScope {
                resource: Some(&token.resource),
                graph_snapshot: Some(graph_snapshot),
            },
            source_ids,
            live,
        )
    }

    /// Test-only unscoped intent commit; production passes a checked token.
    #[cfg(test)]
    pub(crate) fn commit_forget_intent_scoped(
        &self,
        current: &mut Document,
        next: Document,
        graph_snapshot: u64,
        expected: WorkingMemoryExpectation,
        source_ids: &[String],
        live: impl FnOnce() -> bool,
    ) -> Result<(), ProfileIntentError> {
        self.commit_scoped_intent(
            current,
            next,
            expected,
            CommitScope {
                graph_snapshot: Some(graph_snapshot),
                ..CommitScope::default()
            },
            source_ids,
            live,
        )
    }

    fn commit_scoped_intent(
        &self,
        current: &mut Document,
        next: Document,
        expected: WorkingMemoryExpectation,
        scope: CommitScope<'_>,
        source_ids: &[String],
        live: impl FnOnce() -> bool,
    ) -> Result<(), ProfileIntentError> {
        let db = &self.0;
        db.retry().map_err(before)?;
        db.ensure_writable()?;
        let seq = {
            let mut conn = db.conn.lock().expect("memory sqlite");
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(before)?;
            migration_guard(&tx).map_err(before)?;
            let r = row(&tx).map_err(before)?;
            legacy_guard(&db.path, Some(&r)).map_err(before)?;
            let actual = snapshot(&tx, r.clone()).map_err(before)?;
            if scope
                .resource
                .is_some_and(|resource| resource != actual.resource)
                || r.version != expected.version
                || actual.epoch != expected.epoch
                || current.generation != expected.epoch
                || next.generation != expected.epoch
                || current.forget_recovery_marker
                || next.forget_recovery_marker
            {
                return Err(ProfileIntentError::Stale);
            }
            for key in ["pending_forget", "profile_commit", PROFILE_INTENT] {
                if text_body(&tx, key).map_err(before)?.is_some() {
                    return Err(before(Error::Conflict).into());
                }
            }
            if current.pending_forget.is_some() || current.profile_commit.is_some() {
                return Err(before(Error::Conflict).into());
            }
            if let Some(graph) = scope.graph_snapshot
                && commit_snapshot(&tx).map_err(before)? != graph
            {
                return Err(ProfileIntentError::Stale);
            }
            let refs = source_refs(&tx, source_ids).map_err(before)?;
            if refs.iter().any(|id| {
                !current.sources.iter().any(|source| &source.id == id)
                    || !next.sources.iter().any(|source| &source.id == id)
            }) {
                return Err(before(Error::MissingSource).into());
            }
            let (kind, intent_hash, profile_hash) = match scope.graph_snapshot {
                None => {
                    if next.pending_forget.is_some() {
                        return Err(before(Error::Conflict).into());
                    }
                    let update = next
                        .profile_commit
                        .as_ref()
                        .ok_or_else(|| before(Error::Conflict))?;
                    if update.origin != r.legacy_profile().map_err(before)? {
                        return Err(ProfileIntentError::Stale);
                    }
                    let hash = digest(update).map_err(before)?;
                    (IntentKind::Profile, hash.clone(), Some(hash))
                }
                Some(_) => {
                    if next.profile_commit.is_some() {
                        return Err(before(Error::Conflict).into());
                    }
                    let pending = next
                        .pending_forget
                        .as_ref()
                        .ok_or_else(|| before(Error::Conflict))?;
                    let (old, body, ids) = pending_details(pending).map_err(before)?;
                    if let Some(markdown) = &pending.markdown {
                        if markdown.expected != r.markdown
                            || body.is_some()
                            || markdown.version != expected.version
                            || markdown.epoch != expected.epoch
                            || markdown.resource != actual.resource
                        {
                            return Err(ProfileIntentError::Stale);
                        }
                    } else if old != r.legacy_profile().map_err(before)? {
                        return Err(ProfileIntentError::Stale);
                    }
                    source_refs(&tx, &ids).map_err(before)?;
                    if ids.iter().any(|id| {
                        !current.sources.iter().any(|source| &source.id == id)
                            || !next.sources.iter().any(|source| &source.id == id)
                    }) {
                        return Err(before(Error::MissingSource).into());
                    }
                    if refs.iter().any(|id| ids.contains(id)) {
                        return Err(before(Error::MissingSource).into());
                    }
                    let profile_hash = body
                        .map(|body| profile_digest(old, body))
                        .transpose()
                        .map_err(before)?;
                    (
                        IntentKind::Forget,
                        digest(pending).map_err(before)?,
                        profile_hash,
                    )
                }
            };
            let binding = ProfileIntentBinding {
                expected,
                kind,
                intent_hash,
                profile_hash,
                source_ids: refs,
            };
            diff(&tx, current, &next).map_err(before)?;
            let encoded = serde_json::to_string(&binding).map_err(before)?;
            tx.execute(
                "INSERT INTO texts(name,body) VALUES (?1,?2)",
                params![PROFILE_INTENT, encoded],
            )
            .map_err(before)?;
            let seq = next_commit_seq(&tx).map_err(before)?;
            #[cfg(test)]
            if let Some(hook) = db.before_commit.lock().expect("sqlite commit hook").clone() {
                hook(&db.path).map_err(before)?;
            }
            db.sync().map_err(before)?;
            if !live() {
                return Err(before(Error::Retired).into());
            }
            tx.commit().map_err(before)?;
            seq
        };
        match db.after_commit(seq) {
            Ok(()) => {
                *current = next;
                Ok(())
            }
            Err(e) => {
                if e.visible() {
                    *current = next;
                }
                Err(e.into())
            }
        }
    }

    pub(crate) fn apply_profile_commit(
        &self,
        current: &mut Document,
    ) -> Result<bool, WriteFailure> {
        let db = &self.0;
        db.retry().map_err(before)?;
        db.ensure_writable()?;
        let seq = {
            let mut conn = db.conn.lock().expect("memory sqlite");
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(before)?;
            migration_guard(&tx).map_err(before)?;
            let binding = intent_binding(&tx).map_err(before)?;
            let stored: Option<super::super::TextCommit> =
                payload(&tx, "profile_commit").map_err(before)?;
            if binding.is_none()
                && stored.is_none()
                && current.profile_commit.is_none()
                && current.pending_forget.is_none()
                && text_body(&tx, "pending_forget").map_err(before)?.is_none()
            {
                let existing = row(&tx).map_err(before)?;
                legacy_guard(&db.path, Some(&existing)).map_err(before)?;
                db.sync().map_err(before)?;
                return Ok(false);
            }
            let binding = binding.ok_or_else(|| before(Error::Conflict))?;
            let update = stored.ok_or_else(|| before(Error::Conflict))?;
            let hash = digest(&update).map_err(before)?;
            if binding.profile_hash.as_ref() != Some(&hash)
                || current
                    .profile_commit
                    .as_ref()
                    .map(digest)
                    .transpose()
                    .map_err(before)?
                    .as_ref()
                    != Some(&hash)
                || text_body(&tx, "pending_forget").map_err(before)?.is_some()
                || current.pending_forget.is_some()
            {
                return Err(before(Error::Conflict));
            }
            let epoch = counter(&tx, "generation", 0).map_err(before)?;
            let marker = meta(&tx, "forget_recovery_marker")
                .map_err(before)?
                .unwrap_or(0);
            let authorized_epoch = match binding.kind {
                IntentKind::Profile => {
                    if binding.intent_hash != hash || marker != 0 || current.forget_recovery_marker
                    {
                        return Err(before(Error::Conflict));
                    }
                    binding.expected.epoch
                }
                IntentKind::Forget => {
                    if marker != 1 || !current.forget_recovery_marker {
                        return Err(before(Error::Conflict));
                    }
                    binding
                        .expected
                        .epoch
                        .checked_add(1)
                        .ok_or_else(|| before(Error::Corrupt))?
                }
            };
            if epoch != authorized_epoch || current.generation != epoch {
                return Err(before(Error::Stale));
            }
            let mut r = row(&tx).map_err(before)?;
            legacy_guard(&db.path, Some(&r)).map_err(before)?;
            if r.version != binding.expected.version
                || r.legacy_profile().map_err(before)? != update.origin
            {
                return Err(before(Error::Stale));
            }
            let refs = source_refs(&tx, &binding.source_ids).map_err(before)?;
            match binding.kind {
                IntentKind::Forget => r.source_ids = refs,
                IntentKind::Profile => {
                    for id in refs {
                        if !r.source_ids.contains(&id) {
                            r.source_ids.push(id);
                        }
                    }
                }
            }
            r.replace_legacy_facts(&update.body).map_err(before)?;
            let encoded = serde_json::to_string(&r).map_err(before)?;
            tx.execute(
                "UPDATE texts SET body=?1 WHERE name=?2",
                params![encoded, KEY],
            )
            .map_err(before)?;
            tx.execute(
                "DELETE FROM texts WHERE name IN (?1,?2)",
                params!["profile_commit", PROFILE_INTENT],
            )
            .map_err(before)?;
            let seq = next_commit_seq(&tx).map_err(before)?;
            #[cfg(test)]
            if let Some(hook) = db.before_commit.lock().expect("sqlite commit hook").clone() {
                hook(&db.path).map_err(before)?;
            }
            db.sync().map_err(before)?;
            tx.commit().map_err(before)?;
            seq
        };
        match db.after_commit(seq) {
            Ok(()) => {
                current.profile_commit = None;
                Ok(true)
            }
            Err(e) => {
                if e.visible() {
                    current.profile_commit = None;
                }
                Err(e)
            }
        }
    }

    pub(crate) fn initialize_working_memory(&self) -> Result<WorkingMemorySnapshot, Error> {
        let db = &self.0;
        db.retry().map_err(|_| Error::Persistence)?;
        db.ensure_writable().map_err(|_| Error::Persistence)?;
        let (result, seq) = {
            let mut conn = db.conn.lock().expect("memory sqlite");
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| Error::Persistence)?;
            let marker = meta(&tx, MARKER).map_err(|_| Error::Persistence)?;
            migration_guard(&tx)?;
            for name in ["pending_forget", "profile_commit", PROFILE_INTENT] {
                if text_body(&tx, name)
                    .map_err(|_| Error::Persistence)?
                    .is_some()
                {
                    return Err(Error::Conflict);
                }
            }
            let existing = text_body(&tx, KEY).map_err(|_| Error::Persistence)?;
            match marker {
                Some(1) => {
                    let r = row(&tx)?;
                    legacy_guard(&db.path, Some(&r))?;
                    let result = snapshot(&tx, r)?;
                    db.sync().map_err(|_| Error::Persistence)?;
                    return Ok(result);
                }
                Some(_) => return Err(Error::Corrupt),
                None if existing.is_some() => return Err(Error::Conflict),
                None => {}
            }
            legacy_guard(&db.path, None)?;
            let r = WorkingMemoryRow::pristine_with_empty_facts(Vec::new());
            let encoded = serde_json::to_string(&r).map_err(|_| Error::Persistence)?;
            tx.execute(
                "INSERT INTO texts(name,body) VALUES (?1,?2)",
                params![KEY, encoded],
            )
            .map_err(|_| Error::Persistence)?;
            write_meta(&tx, MARKER, 1).map_err(|_| Error::Persistence)?;
            write_meta(&tx, "format", STORE_FORMAT).map_err(|_| Error::Persistence)?;
            let result = snapshot(&tx, r)?;
            let seq = next_commit_seq(&tx).map_err(|_| Error::Persistence)?;
            #[cfg(test)]
            if let Some(hook) = db.before_commit.lock().expect("sqlite commit hook").clone() {
                hook(&db.path).map_err(|_| Error::Persistence)?;
            }
            tx.commit().map_err(|_| Error::Persistence)?;
            (result, seq)
        };
        db.after_commit(seq).map_err(|_| Error::Persistence)?;
        Ok(result)
    }

    pub(crate) fn read_working_memory(&self) -> Result<WorkingMemorySnapshot, Error> {
        let db = &self.0;
        db.retry().map_err(|_| Error::Persistence)?;
        let mut conn = db.conn.lock().expect("memory sqlite");
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(|_| Error::Persistence)?;
        let r = row(&tx)?;
        legacy_guard(&db.path, Some(&r))?;
        migration_guard(&tx)?;
        if text_body(&tx, "pending_forget")
            .map_err(|_| Error::Persistence)?
            .is_some()
            || text_body(&tx, "profile_commit")
                .map_err(|_| Error::Persistence)?
                .is_some()
            || text_body(&tx, PROFILE_INTENT)
                .map_err(|_| Error::Persistence)?
                .is_some()
        {
            return Err(Error::Conflict);
        }
        let result = snapshot(&tx, r)?;
        // A different Store may have committed but not yet synced the directory.
        // Sync while the read transaction still pins the snapshot.
        db.sync().map_err(|_| Error::Persistence)?;
        Ok(result)
    }

    /// Test-only view of the legacy 档案 projection used by the retired file format.
    #[cfg(test)]
    pub(crate) fn profile_snapshot(&self) -> Result<LegacyProfileSnapshot, Error> {
        let snapshot = self.read_working_memory()?;
        Ok(LegacyProfileSnapshot {
            text: snapshot.row.legacy_profile()?.to_owned(),
            expected: WorkingMemoryExpectation {
                version: snapshot.row.version,
                epoch: snapshot.epoch,
            },
        })
    }

    /// Test-only unscoped 档案 replacement; the host path uses
    /// [`Self::replace_legacy_profile_token`] with a checked token.
    #[cfg(test)]
    pub(crate) fn replace_legacy_profile(
        &self,
        expected: WorkingMemoryExpectation,
        body: &str,
        source_ids: &[String],
        live: impl FnOnce() -> bool,
    ) -> Result<LegacyProfileSnapshot, Error> {
        self.replace_legacy_profile_inner(expected, None, body, source_ids, live)
    }

    pub(crate) fn replace_legacy_profile_token(
        &self,
        token: &ProfileToken,
        body: &str,
        source_ids: &[String],
        live: impl FnOnce() -> bool,
    ) -> Result<LegacyProfileSnapshot, Error> {
        self.replace_legacy_profile_inner(
            token.expected,
            Some(&token.resource),
            body,
            source_ids,
            live,
        )
    }

    fn replace_legacy_profile_inner(
        &self,
        expected: WorkingMemoryExpectation,
        resource: Option<&str>,
        body: &str,
        source_ids: &[String],
        live: impl FnOnce() -> bool,
    ) -> Result<LegacyProfileSnapshot, Error> {
        let db = &self.0;
        db.retry().map_err(|_| Error::Persistence)?;
        db.ensure_writable().map_err(|_| Error::Persistence)?;
        let (result, seq) = {
            let mut conn = db.conn.lock().expect("memory sqlite");
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| Error::Persistence)?;
            let mut r = row(&tx)?;
            legacy_guard(&db.path, Some(&r))?;
            migration_guard(&tx)?;
            for name in ["pending_forget", "profile_commit", PROFILE_INTENT] {
                if text_body(&tx, name)
                    .map_err(|_| Error::Persistence)?
                    .is_some()
                {
                    return Err(Error::Conflict);
                }
            }
            let current = snapshot(&tx, r.clone())?;
            if resource.is_some_and(|resource| resource != current.resource)
                || current.epoch != expected.epoch
                || r.version != expected.version
            {
                return Err(Error::Stale);
            }
            for id in source_ids {
                let exists: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM sources WHERE id=?1)",
                        [id],
                        |r| r.get(0),
                    )
                    .map_err(|_| Error::Persistence)?;
                if !exists {
                    return Err(Error::MissingSource);
                }
                if !r.source_ids.contains(id) {
                    r.source_ids.push(id.clone());
                }
            }
            r.replace_legacy_facts(body)?;
            let encoded = serde_json::to_string(&r).map_err(|_| Error::Persistence)?;
            tx.execute(
                "UPDATE texts SET body=?1 WHERE name=?2",
                params![encoded, KEY],
            )
            .map_err(|_| Error::Persistence)?;
            let result = LegacyProfileSnapshot {
                text: body.to_owned(),
                expected: WorkingMemoryExpectation {
                    version: r.version,
                    epoch: current.epoch,
                },
            };
            let seq = next_commit_seq(&tx).map_err(|_| Error::Persistence)?;
            #[cfg(test)]
            if let Some(hook) = db.before_commit.lock().expect("sqlite commit hook").clone() {
                hook(&db.path).map_err(|_| Error::Persistence)?;
            }
            db.sync().map_err(|_| Error::Persistence)?;
            if !live() {
                return Err(Error::Retired);
            }
            tx.commit().map_err(|_| Error::Persistence)?;
            (result, seq)
        };
        db.after_commit(seq).map_err(|_| Error::Persistence)?;
        Ok(result)
    }

    /// Test-only unscoped replacement; the host path is [`Self::replace_working_memory_scoped`].
    #[cfg(test)]
    pub(crate) fn replace_working_memory(
        &self,
        expected: WorkingMemoryExpectation,
        markdown: String,
        source_ids: &[String],
        live: impl FnOnce() -> bool,
    ) -> Result<WorkingMemorySnapshot, Error> {
        self.replace_working_memory_scoped(expected, None, markdown, source_ids, live)
    }

    pub(crate) fn replace_working_memory_scoped(
        &self,
        expected: WorkingMemoryExpectation,
        resource: Option<&str>,
        markdown: String,
        source_ids: &[String],
        live: impl FnOnce() -> bool,
    ) -> Result<WorkingMemorySnapshot, Error> {
        let db = &self.0;
        db.retry().map_err(|_| Error::Persistence)?;
        db.ensure_writable().map_err(|_| Error::Persistence)?;
        let (result, seq) = {
            let mut conn = db.conn.lock().expect("memory sqlite");
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| Error::Persistence)?;
            let mut r = row(&tx)?;
            legacy_guard(&db.path, Some(&r))?;
            migration_guard(&tx)?;
            for name in ["pending_forget", "profile_commit", PROFILE_INTENT] {
                if text_body(&tx, name)
                    .map_err(|_| Error::Persistence)?
                    .is_some()
                {
                    return Err(Error::Conflict);
                }
            }
            let current = snapshot(&tx, r.clone())?;
            if current.epoch != expected.epoch
                || r.version != expected.version
                || resource.is_some_and(|resource| resource != current.resource)
            {
                return Err(Error::Stale);
            }
            for id in source_ids {
                let exists: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM sources WHERE id=?1)",
                        [id],
                        |r| r.get(0),
                    )
                    .map_err(|_| Error::Persistence)?;
                if !exists {
                    return Err(Error::MissingSource);
                }
                if !r.source_ids.contains(id) {
                    r.source_ids.push(id.clone());
                }
            }
            r.version = r.version.checked_add(1).ok_or(Error::Corrupt)?;
            r.markdown = markdown;
            r.legacy_facts = None;
            let encoded = serde_json::to_string(&r).map_err(|_| Error::Persistence)?;
            tx.execute(
                "UPDATE texts SET body=?1 WHERE name=?2",
                params![encoded, KEY],
            )
            .map_err(|_| Error::Persistence)?;
            let result = snapshot(&tx, r)?;
            let seq = next_commit_seq(&tx).map_err(|_| Error::Persistence)?;
            #[cfg(test)]
            if let Some(hook) = db.before_commit.lock().expect("sqlite commit hook").clone() {
                hook(&db.path).map_err(|_| Error::Persistence)?;
            }
            // Confirm any preceding commit from another Store before this one.
            db.sync().map_err(|_| Error::Persistence)?;
            if !live() {
                return Err(Error::Retired);
            }
            tx.commit().map_err(|_| Error::Persistence)?;
            (result, seq)
        };
        db.after_commit(seq).map_err(|_| Error::Persistence)?;
        Ok(result)
    }
}
