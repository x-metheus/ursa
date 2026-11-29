//! One file replacement, including the uncertain interval after rename.
//!
//! The caller holds its document lock. A verified visible replacement can
//! retry directory sync. Guarded replacements can also recover pending bytes
//! before writing. An unverified replacement stops all writes.
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

#[derive(Debug)]
pub(crate) enum WriteFailure {
    BeforeRename(io::Error),
    DirectorySync(io::Error),
    Blocked(io::Error),
}
impl WriteFailure {
    pub(crate) fn into_io(self) -> io::Error {
        io::Error::other(self)
    }
}
impl std::fmt::Display for WriteFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BeforeRename(error) => write!(f, "BeforeRename: {error}"),
            Self::DirectorySync(error) => write!(f, "AfterRename: {error}"),
            Self::Blocked(error) => error.fmt(f),
        }
    }
}
impl std::error::Error for WriteFailure {}

#[derive(Debug)]
pub(crate) enum RecoveryFailure {
    DirectorySync(io::Error),
    Frozen(io::Error),
}

impl RecoveryFailure {
    fn into_io(self) -> io::Error {
        match self {
            Self::DirectorySync(error) | Self::Frozen(error) => error,
        }
    }
}

#[derive(Default)]
struct State {
    pending: Option<Vec<u8>>,
    frozen: Option<String>,
}

#[cfg(test)]
type DirectorySyncHook = dyn Fn(&Path) -> io::Result<()> + Send;

pub(crate) struct DurableFile {
    path: PathBuf,
    temporary: PathBuf,
    state: Mutex<State>,
    #[cfg(test)]
    before_sync: Mutex<Option<Box<DirectorySyncHook>>>,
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

    #[cfg(test)]
    pub(crate) fn set_before_sync(&self, hook: impl Fn(&Path) -> io::Result<()> + Send + 'static) {
        *self.before_sync.lock().expect("directory sync hook") = Some(Box::new(hook));
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Replace the document only when there is no earlier replacement to recover.
    pub(crate) fn replace(&self, bytes: &[u8]) -> Result<(), WriteFailure> {
        let mut state = self.state.lock().expect("durable file");
        if let Some(reason) = &state.frozen {
            return Err(WriteFailure::Blocked(io::Error::other(reason.clone())));
        }
        if state.pending.is_some() {
            return Err(WriteFailure::Blocked(io::Error::other(
                "a previous replacement still needs directory sync",
            )));
        }
        self.write(
            &mut state,
            bytes,
            |tmp, path| fs::rename(tmp, path).map(|()| true),
            &mut |_| Ok(()),
        )
        .map(|_| ())
    }

    pub(crate) fn retry(&self) -> io::Result<()> {
        self.retry_pending().map_err(RecoveryFailure::into_io)
    }

    pub(crate) fn retry_pending(&self) -> Result<(), RecoveryFailure> {
        self.recover(&mut self.state.lock().expect("durable file"), &mut |_| {
            Ok(())
        })
    }

    fn recover(
        &self,
        state: &mut State,
        before_sync: &mut impl FnMut(&Path) -> io::Result<()>,
    ) -> Result<(), RecoveryFailure> {
        if let Some(reason) = &state.frozen {
            return Err(RecoveryFailure::Frozen(io::Error::other(reason.clone())));
        }
        if let Some(pending) = &state.pending {
            if fs::read(&self.path).ok().as_deref() != Some(pending.as_slice()) {
                let reason = "visible document could not be verified; writes stopped until reopen";
                state.frozen = Some(reason.into());
                state.pending = None;
                return Err(RecoveryFailure::Frozen(io::Error::other(reason)));
            }
            self.sync(before_sync)
                .map_err(RecoveryFailure::DirectorySync)?;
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
        self.recover(&mut state, &mut before_sync)
            .map_err(|failure| match failure {
                RecoveryFailure::DirectorySync(error) => WriteFailure::BeforeRename(error),
                RecoveryFailure::Frozen(error) => WriteFailure::Blocked(error),
            })?;
        self.write(&mut state, bytes, rename, &mut before_sync)
    }

    fn write(
        &self,
        state: &mut State,
        bytes: &[u8],
        rename: impl FnOnce(&Path, &Path) -> io::Result<bool>,
        before_sync: &mut impl FnMut(&Path) -> io::Result<()>,
    ) -> Result<bool, WriteFailure> {
        let before = WriteFailure::BeforeRename;
        let mut file = File::create(&self.temporary).map_err(before)?;
        file.write_all(bytes).map_err(before)?;
        file.sync_all().map_err(before)?;
        if !rename(&self.temporary, &self.path).map_err(before)? {
            fs::remove_file(&self.temporary).map_err(before)?;
            return Ok(false);
        }
        if let Err(error) = self.sync(before_sync) {
            if fs::read(&self.path).ok().as_deref() == Some(bytes) {
                state.pending = Some(bytes.to_vec());
                return Err(WriteFailure::DirectorySync(error));
            }
            let reason = format!(
                "visible document could not be verified after rename: {error}; writes stopped until reopen"
            );
            state.frozen = Some(reason.clone());
            return Err(WriteFailure::Blocked(io::Error::other(reason)));
        }
        Ok(true)
    }

    fn sync(&self, before_sync: &mut impl FnMut(&Path) -> io::Result<()>) -> io::Result<()> {
        before_sync(&self.path)?;
        #[cfg(test)]
        if let Some(hook) = self
            .before_sync
            .lock()
            .expect("directory sync hook")
            .as_ref()
        {
            hook(&self.path)?;
        }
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
        assert!(matches!(first, WriteFailure::DirectorySync(_)));
        assert!(matches!(
            file.replace(b"later"),
            Err(WriteFailure::Blocked(_))
        ));
        let next = file
            .replace_guarded(b"later", rename, fail_sync)
            .unwrap_err();
        assert!(matches!(next, WriteFailure::BeforeRename(_)));
        assert_eq!(fs::read(file.path()).unwrap(), b"heard");

        file.retry().unwrap();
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
        assert!(matches!(error, WriteFailure::Blocked(_)));
        assert!(file.replace(b"later").is_err());
        assert_eq!(fs::read(file.path()).unwrap(), b"external change");
        document(dir.path()).replace(b"later").unwrap();
    }
}
