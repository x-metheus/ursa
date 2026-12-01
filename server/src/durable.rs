//! One file replacement, including the uncertain interval after rename.
//!
//! The caller holds its document lock. `ReplacementFile` handles the bytes of
//! a replacement. `DurableFile` retains pending bytes for guarded writes.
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
    Unverified(io::Error),
}

#[derive(Debug)]
pub(crate) struct UncertainWrite(String);

impl UncertainWrite {
    pub(crate) fn is(error: &io::Error) -> bool {
        error.get_ref().is_some_and(|cause| cause.is::<Self>())
    }
}

impl std::fmt::Display for UncertainWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "write outcome is unknown: {}", self.0)
    }
}

impl std::error::Error for UncertainWrite {}

#[cfg(test)]
type DirectorySyncHook = dyn Fn(&Path) -> io::Result<()> + Send;

/// Byte operations for an owner that tracks its own commit state.
pub(crate) struct ReplacementFile {
    path: PathBuf,
    temporary: PathBuf,
    #[cfg(test)]
    before_sync: Mutex<Option<Box<DirectorySyncHook>>>,
}

impl ReplacementFile {
    pub(crate) fn new(path: PathBuf, temporary: PathBuf) -> Self {
        Self {
            path,
            temporary,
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

    pub(crate) fn replace(&self, bytes: &[u8]) -> Result<(), WriteFailure> {
        self.write(bytes, |tmp, path| fs::rename(tmp, path).map(|()| true))
            .map(|_| ())
    }

    /// Retry directory sync, then restore the exact prior snapshot before
    /// rejecting a verified replacement. The owner freezes on uncertainty.
    pub(crate) fn replace_or_restore(&self, bytes: &[u8]) -> io::Result<()> {
        let previous = match fs::read(&self.path) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(WriteFailure::BeforeRename(error).into_io()),
        };
        match self.replace(bytes) {
            Ok(()) => return Ok(()),
            Err(error @ WriteFailure::BeforeRename(_)) => return Err(error.into_io()),
            Err(WriteFailure::Blocked(error)) => {
                return Err(io::Error::other(UncertainWrite(error.to_string())));
            }
            Err(WriteFailure::DirectorySync(_)) => (),
        }
        let error = match self.retry(bytes) {
            Ok(()) => return Ok(()),
            Err(RecoveryFailure::Unverified(error)) => {
                return Err(io::Error::other(UncertainWrite(error.to_string())));
            }
            Err(RecoveryFailure::DirectorySync(error)) => error,
        };
        self.restore(previous.as_deref()).map_err(|restore| {
            io::Error::other(UncertainWrite(format!(
                "could not confirm restoration after directory sync failed ({error}): {restore}; writes stopped until reopen"
            )))
        })?;
        Err(error)
    }

    fn restore(&self, previous: Option<&[u8]>) -> io::Result<()> {
        if let Some(bytes) = previous {
            self.stage(bytes)?;
            fs::rename(&self.temporary, &self.path)?;
        } else {
            fs::remove_file(&self.path)?;
        }
        if let Err(error) = self.sync() {
            let verified = match previous {
                Some(bytes) => fs::read(&self.path).ok().as_deref() == Some(bytes),
                None => fs::symlink_metadata(&self.path)
                    .is_err_and(|error| error.kind() == io::ErrorKind::NotFound),
            };
            if !verified {
                return Err(io::Error::other(format!(
                    "visible restoration could not be verified: {error}"
                )));
            }
            self.sync()?;
        }
        Ok(())
    }

    pub(crate) fn retry(&self, bytes: &[u8]) -> Result<(), RecoveryFailure> {
        let verified = || fs::read(&self.path).ok().as_deref() == Some(bytes);
        // Reverify after the sync attempt before the owner commits or restores.
        match verified().then(|| self.sync()) {
            Some(result) if verified() => result.map_err(RecoveryFailure::DirectorySync),
            _ => Err(RecoveryFailure::Unverified(io::Error::other(
                "visible document could not be verified; writes stopped until reopen",
            ))),
        }
    }

    fn write(
        &self,
        bytes: &[u8],
        rename: impl FnOnce(&Path, &Path) -> io::Result<bool>,
    ) -> Result<bool, WriteFailure> {
        let before = WriteFailure::BeforeRename;
        self.stage(bytes).map_err(before)?;
        if !rename(&self.temporary, &self.path).map_err(before)? {
            fs::remove_file(&self.temporary).map_err(before)?;
            return Ok(false);
        }
        if let Err(error) = self.sync() {
            if fs::read(&self.path).ok().as_deref() == Some(bytes) {
                return Err(WriteFailure::DirectorySync(error));
            }
            return Err(WriteFailure::Blocked(io::Error::other(format!(
                "visible document could not be verified after rename: {error}; writes stopped until reopen"
            ))));
        }
        Ok(true)
    }

    fn stage(&self, bytes: &[u8]) -> io::Result<()> {
        let mut file = File::create(&self.temporary)?;
        file.write_all(bytes)?;
        file.sync_all()
    }

    fn sync(&self) -> io::Result<()> {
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

#[derive(Default)]
enum State {
    #[default]
    Idle,
    Pending(Vec<u8>),
    Frozen(String),
}

pub(crate) struct DurableFile {
    file: ReplacementFile,
    state: Mutex<State>,
}

impl DurableFile {
    pub(crate) fn new(path: PathBuf, temporary: PathBuf) -> Self {
        Self {
            file: ReplacementFile::new(path, temporary),
            state: Mutex::new(State::default()),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_before_sync(&self, hook: impl Fn(&Path) -> io::Result<()> + Send + 'static) {
        self.file.set_before_sync(hook);
    }

    pub(crate) fn path(&self) -> &Path {
        self.file.path()
    }

    pub(crate) fn retry(&self) -> io::Result<()> {
        self.recover(&mut self.state.lock().expect("durable file"))
            .map_err(|failure| match failure {
                RecoveryFailure::DirectorySync(error) | RecoveryFailure::Unverified(error) => error,
            })
    }

    fn recover(&self, state: &mut State) -> Result<(), RecoveryFailure> {
        let bytes = match state {
            State::Idle => return Ok(()),
            State::Pending(bytes) => bytes,
            State::Frozen(reason) => {
                return Err(RecoveryFailure::Unverified(io::Error::other(
                    reason.clone(),
                )));
            }
        };
        let result = self.file.retry(bytes);
        match &result {
            Ok(()) => *state = State::Idle,
            Err(RecoveryFailure::Unverified(error)) => *state = State::Frozen(error.to_string()),
            Err(RecoveryFailure::DirectorySync(_)) => (),
        }
        result
    }

    /// `rename` may refuse a stale turn at the exact commit point.
    pub(crate) fn replace_guarded(
        &self,
        bytes: &[u8],
        rename: impl FnOnce(&Path, &Path) -> io::Result<bool>,
    ) -> Result<bool, WriteFailure> {
        let mut state = self.state.lock().expect("durable file");
        self.recover(&mut state).map_err(|failure| match failure {
            RecoveryFailure::DirectorySync(error) => WriteFailure::BeforeRename(error),
            RecoveryFailure::Unverified(error) => WriteFailure::Blocked(error),
        })?;
        let result = self.file.write(bytes, rename);
        match &result {
            Err(WriteFailure::DirectorySync(_)) => *state = State::Pending(bytes.to_vec()),
            Err(WriteFailure::Blocked(error)) => *state = State::Frozen(error.to_string()),
            _ => (),
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn document(dir: &Path) -> ReplacementFile {
        ReplacementFile::new(dir.join("document.json"), dir.join("document.tmp"))
    }

    fn guarded_document(dir: &Path) -> DurableFile {
        DurableFile::new(dir.join("document.json"), dir.join("document.tmp"))
    }

    fn rename(tmp: &Path, path: &Path) -> io::Result<bool> {
        fs::rename(tmp, path).map(|()| true)
    }

    #[test]
    fn a_visible_document_is_retried_before_the_next_change() {
        let dir = tempfile::tempdir().unwrap();
        let file = guarded_document(dir.path());
        file.replace_guarded(b"old", rename).unwrap();
        file.set_before_sync(|_| Err(io::Error::other("directory sync unavailable")));

        let first = file.replace_guarded(b"heard", rename).unwrap_err();
        assert!(matches!(first, WriteFailure::DirectorySync(_)));
        let next = file.replace_guarded(b"later", rename).unwrap_err();
        assert!(matches!(next, WriteFailure::BeforeRename(_)));
        assert_eq!(fs::read(file.path()).unwrap(), b"heard");

        file.set_before_sync(|_| Ok(()));
        file.retry().unwrap();
        file.replace_guarded(b"later", rename).unwrap();
        assert_eq!(fs::read(file.path()).unwrap(), b"later");
    }

    #[test]
    fn rollback_retries_sync_of_the_restored_absence() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let file = document(dir.path());
        let attempts = AtomicUsize::new(0);
        file.set_before_sync(move |path| {
            let attempt = attempts.fetch_add(1, Ordering::Relaxed);
            match attempt {
                0 | 1 => assert_eq!(fs::read(path)?, b"candidate"),
                2 | 3 => assert_eq!(
                    fs::symlink_metadata(path).unwrap_err().kind(),
                    io::ErrorKind::NotFound
                ),
                _ => assert_eq!(fs::read(path)?, b"later"),
            }
            if attempt < 3 {
                return Err(io::Error::other("test directory sync error"));
            }
            Ok(())
        });

        let rejection = file.replace_or_restore(b"candidate").unwrap_err();
        assert_eq!(rejection.to_string(), "test directory sync error");
        assert!(!file.path().exists());
        file.replace_or_restore(b"later").unwrap();
    }

    #[test]
    fn rollback_that_cannot_replace_the_candidate_is_uncertain() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let file = document(dir.path());
        file.replace(b"old").unwrap();
        let temporary = file.temporary.clone();
        let attempts = AtomicUsize::new(0);
        file.set_before_sync(move |path| {
            assert_eq!(fs::read(path)?, b"candidate");
            match attempts.fetch_add(1, Ordering::Relaxed) {
                0 => (),
                1 => fs::create_dir(&temporary)?,
                _ => panic!("the candidate must never be synced after rollback fails"),
            }
            Err(io::Error::other("test directory sync error"))
        });

        let uncertainty = file.replace_or_restore(b"candidate").unwrap_err();
        assert!(UncertainWrite::is(&uncertainty));
        assert_eq!(fs::read(file.path()).unwrap(), b"candidate");
    }

    #[test]
    fn a_candidate_changed_during_sync_retry_cannot_be_rolled_back() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let file = document(dir.path());
        file.replace(b"old").unwrap();
        let attempts = AtomicUsize::new(0);
        file.set_before_sync(move |path| {
            match attempts.fetch_add(1, Ordering::Relaxed) {
                0 => (),
                1 => fs::write(path, b"external change")?,
                _ => panic!("the changed file must remain untouched"),
            }
            Err(io::Error::other("test directory sync error"))
        });

        let error = file.replace_or_restore(b"candidate").unwrap_err();
        assert!(UncertainWrite::is(&error));
        assert_eq!(fs::read(file.path()).unwrap(), b"external change");
    }

    #[test]
    fn an_unverified_rename_stops_writes_until_the_file_is_reopened() {
        let dir = tempfile::tempdir().unwrap();
        let file = guarded_document(dir.path());
        file.set_before_sync(|path| {
            fs::write(path, b"external change")?;
            Err(io::Error::other("directory sync unavailable"))
        });
        let error = file.replace_guarded(b"candidate", rename).unwrap_err();
        assert!(matches!(error, WriteFailure::Blocked(_)));
        assert!(file.replace_guarded(b"later", rename).is_err());
        assert_eq!(fs::read(file.path()).unwrap(), b"external change");
        document(dir.path()).replace(b"later").unwrap();
    }
}
