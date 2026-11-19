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
}
impl DurableFile {
    pub(crate) fn new(path: PathBuf, temporary: PathBuf) -> Self {
        Self {
            path,
            temporary,
            state: Mutex::new(State::default()),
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
    /// seam supports fault injection at the directory durability boundary.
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
        File::open(self.path.parent().expect("document directory"))?.sync_all()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn document(dir: &Path) -> DurableFile {
        DurableFile::new(dir.join("document.json"), dir.join("document.tmp"))
    }

    #[test]
    fn a_visible_document_is_retried_before_the_next_change() {
        let dir = tempfile::tempdir().unwrap();
        let file = document(dir.path());
        file.replace(b"old").unwrap();
        let rename = |tmp: &Path, path: &Path| fs::rename(tmp, path).map(|()| true);
        let fail_sync = |_: &Path| Err(io::Error::other("directory sync unavailable"));

        let first = file
            .replace_guarded(b"heard", rename, fail_sync)
            .unwrap_err();
        assert!(first.visible());
        assert!(file.has_pending());
        let next = file
            .replace_guarded(b"later", rename, fail_sync)
            .unwrap_err();
        assert_eq!(next.phase, SavePhase::BeforeRename);
        assert_eq!(fs::read(file.path()).unwrap(), b"heard");

        file.retry().unwrap();
        assert!(!file.has_pending());
        file.replace(b"later").unwrap();
        assert_eq!(fs::read(file.path()).unwrap(), b"later");
    }

    #[test]
    fn an_unverified_rename_stops_writes_until_the_file_is_reopened() {
        let dir = tempfile::tempdir().unwrap();
        let file = document(dir.path());
        let error = file
            .replace_guarded(
                b"candidate",
                |tmp, path| fs::rename(tmp, path).map(|()| true),
                |path| {
                    fs::write(path, b"external change")?;
                    Err(io::Error::other("directory sync unavailable"))
                },
            )
            .unwrap_err();
        assert_eq!(error.phase, SavePhase::AfterRename);
        assert!(!error.visible());
        assert!(file.replace(b"later").is_err());
        assert_eq!(fs::read(file.path()).unwrap(), b"external change");
        document(dir.path()).replace(b"later").unwrap();
    }
}
