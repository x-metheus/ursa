//! One file replacement, including the uncertain interval after rename.
//!
//! The caller holds its document lock. A verified visible replacement is
//! adopted even when directory sync fails; the next replacement first makes
//! that same document durable. An unverified replacement stops all writes.
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SavePhase {
    BeforeRename,
    AfterRename,
}

#[derive(Debug)]
pub(crate) struct WriteFailure {
    pub(crate) phase: SavePhase,
    error: io::Error,
    visible: bool,
}
impl WriteFailure {
    pub(crate) fn new(phase: SavePhase, error: io::Error, visible: bool) -> Self {
        Self {
            phase,
            error,
            visible,
        }
    }

    pub(crate) fn visible(&self) -> bool {
        self.visible
    }

    pub(crate) fn into_io(self) -> io::Error {
        io::Error::other(self)
    }
}
impl std::fmt::Display for WriteFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}: {}", self.phase, self.error)
    }
}
impl std::error::Error for WriteFailure {}

#[derive(Default)]
struct State {
    pending: Option<Vec<u8>>,
    frozen: Option<String>,
}

pub(crate) struct DurableFile {
    path: PathBuf,
    temporary: PathBuf,
    state: Mutex<State>,
    #[cfg(test)]
    before_sync: Mutex<Option<crate::JobDirectorySyncHook>>,
}
impl DurableFile {
    pub(crate) fn new(path: PathBuf, temporary: PathBuf) -> Self {
        Self {
            path,
            temporary,
            state: Mutex::new(State::default()),
            #[cfg(test)]
            before_sync: Mutex::new(None),
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn replace(&self, bytes: &[u8]) -> Result<(), WriteFailure> {
        self.replace_guarded(
            bytes,
            |tmp, path| fs::rename(tmp, path).map(|()| true),
            |_| Ok(()),
        )
        .map(|_| ())
    }

    pub(crate) fn has_pending(&self) -> bool {
        self.state.lock().expect("durable file").pending.is_some()
    }

    pub(crate) fn retry(&self) -> io::Result<()> {
        self.recover(&mut self.state.lock().expect("durable file"), &mut |_| {
            Ok(())
        })
    }

    fn recover(
        &self,
        state: &mut State,
        before_sync: &mut impl FnMut(&Path) -> io::Result<()>,
    ) -> io::Result<()> {
        if let Some(reason) = &state.frozen {
            return Err(io::Error::other(reason.clone()));
        }
        if let Some(pending) = &state.pending {
            if fs::read(&self.path).ok().as_deref() != Some(pending.as_slice()) {
                let reason = "visible document could not be verified; writes stopped until reopen";
                state.frozen = Some(reason.into());
                state.pending = None;
                return Err(io::Error::other(reason));
            }
            self.sync(before_sync)?;
            state.pending = None;
        }
        Ok(())
    }

    /// `rename` may refuse a stale turn at the exact commit point. The sync
    /// hook is supplied by the Job fault harness; neither hook owns the write.
    pub(crate) fn replace_guarded(
        &self,
        bytes: &[u8],
        rename: impl FnOnce(&Path, &Path) -> io::Result<bool>,
        mut before_sync: impl FnMut(&Path) -> io::Result<()>,
    ) -> Result<bool, WriteFailure> {
        let mut state = self.state.lock().expect("durable file");
        let before = |error| WriteFailure {
            phase: SavePhase::BeforeRename,
            error,
            visible: false,
        };
        self.recover(&mut state, &mut before_sync).map_err(before)?;
        let mut file = File::create(&self.temporary).map_err(before)?;
        file.write_all(bytes).map_err(before)?;
        file.sync_all().map_err(before)?;
        if !rename(&self.temporary, &self.path).map_err(before)? {
            fs::remove_file(&self.temporary).map_err(before)?;
            return Ok(false);
        }
        if let Err(error) = self.sync(&mut before_sync) {
            let visible = fs::read(&self.path).ok().as_deref() == Some(bytes);
            if visible {
                state.pending = Some(bytes.to_vec());
            } else {
                state.frozen = Some(format!(
                    "visible document could not be verified after rename: {error}; writes stopped until reopen"
                ));
            }
            return Err(WriteFailure {
                phase: SavePhase::AfterRename,
                error,
                visible,
            });
        }
        Ok(true)
    }

    fn sync(&self, before_sync: &mut impl FnMut(&Path) -> io::Result<()>) -> io::Result<()> {
        before_sync(&self.path)?;
        #[cfg(test)]
        if let Some(hook) = self.before_sync.lock().expect("file sync hook").clone() {
            hook(&self.path)?;
        }
        File::open(self.path.parent().expect("document directory"))?.sync_all()
    }

    /// Update the caller's document whenever the new bytes became visible,
    /// while still returning an error until their durability is established.
    pub(crate) fn commit<T: serde::Serialize>(&self, current: &mut T, next: T) -> io::Result<()> {
        let bytes = serde_json::to_vec_pretty(&next).map_err(io::Error::other)?;
        let saved = self.replace(&bytes);
        if saved
            .as_ref()
            .map_or_else(|error| error.visible(), |_| true)
        {
            *current = next;
        }
        saved.map_err(WriteFailure::into_io)
    }

    #[cfg(test)]
    pub(crate) fn set_before_sync(&self, hook: Option<crate::JobDirectorySyncHook>) {
        *self.before_sync.lock().expect("file sync hook") = hook;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn file(name: &str) -> DurableFile {
        let dir = std::env::temp_dir().join(format!(
            "ursa-durable-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        DurableFile::new(dir.join("document.json"), dir.join("document.tmp"))
    }

    #[test]
    fn a_visible_document_is_adopted_and_retried_before_the_next_change() {
        let file = file("retry");
        let mut current = "old".to_owned();
        file.commit(&mut current, "old".to_owned()).unwrap();
        let fail = Arc::new(AtomicBool::new(true));
        let failure = Arc::clone(&fail);
        file.set_before_sync(Some(Arc::new(move |_| {
            if failure.load(Ordering::SeqCst) {
                Err(std::io::Error::other("directory sync unavailable"))
            } else {
                Ok(())
            }
        })));
        assert!(file.commit(&mut current, "heard".to_owned()).is_err());
        assert_eq!(
            current, "heard",
            "a visible sentence must not be rolled back in memory"
        );
        assert!(file.commit(&mut current, "later".to_owned()).is_err());
        assert_eq!(
            current, "heard",
            "the next change waits for the earlier write"
        );
        assert_eq!(std::fs::read_to_string(file.path()).unwrap(), "\"heard\"");
        fail.store(false, Ordering::SeqCst);
        file.commit(&mut current, "later".to_owned()).unwrap();
        assert_eq!(current, "later");
        assert_eq!(std::fs::read_to_string(file.path()).unwrap(), "\"later\"");
        std::fs::remove_dir_all(file.path().parent().unwrap()).unwrap();
    }

    #[test]
    fn an_unverified_rename_stops_writes_until_the_file_is_reopened() {
        let file = file("unverified");
        file.set_before_sync(Some(Arc::new(|path| {
            std::fs::write(path, b"external change")?;
            Err(std::io::Error::other("directory sync unavailable"))
        })));
        let mut current = "old".to_owned();
        assert!(file.commit(&mut current, "candidate".to_owned()).is_err());
        assert_eq!(current, "old");
        file.set_before_sync(None);
        assert!(file.commit(&mut current, "later".to_owned()).is_err());
        assert_eq!(
            std::fs::read_to_string(file.path()).unwrap(),
            "external change"
        );
        std::fs::remove_dir_all(file.path().parent().unwrap()).unwrap();
    }
}
