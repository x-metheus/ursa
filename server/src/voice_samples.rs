//! Explicit, process-scoped local experiments. Never enabled by default.
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

const MARKER: &str = ".ursa-voice-samples";

pub struct VoiceSamples {
    directory: PathBuf,
    manifest: Mutex<File>,
    labels: serde_json::Value,
}

impl VoiceSamples {
    /// A new directory is required for every process/window; old recordings are never reused.
    pub fn from_env() -> Result<Option<Self>, String> {
        let Some(directory) = std::env::var_os("URSA_VOICE_SAMPLES_DIR") else {
            return Ok(None);
        };
        let label = |name: &str| {
            std::env::var(name)
                .ok()
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        };
        let split = label("URSA_VOICE_SAMPLES_SPLIT");
        if split
            .as_deref()
            .is_some_and(|v| !matches!(v, "registration" | "calibration" | "holdout"))
        {
            return Err(
                "URSA_VOICE_SAMPLES_SPLIT must be registration, calibration or holdout".into(),
            );
        }
        Self::create(
            Path::new(&directory),
            serde_json::json!({
                "speaker": label("URSA_VOICE_SAMPLES_SPEAKER"),
                "split": split,
                "day": label("URSA_VOICE_SAMPLES_DAY"),
                "scenario": label("URSA_VOICE_SAMPLES_SCENARIO"),
            }),
        )
        .map(Some)
    }

    /// Open an explicitly configured experiment without changing process environment.
    pub fn create(directory: &Path, labels: serde_json::Value) -> Result<Self, String> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new()
                .mode(0o700)
                .create(directory)
                .map_err(|e| e.to_string())?;
        }
        #[cfg(not(unix))]
        fs::create_dir(directory).map_err(|e| e.to_string())?;
        let directory = fs::canonicalize(directory).map_err(|e| e.to_string())?;
        let marker = serde_json::to_vec(&directory).map_err(|e| e.to_string())?;
        private_file(&directory.join(MARKER))?
            .write_all(&marker)
            .map_err(|e| e.to_string())?;
        let manifest = private_file(&directory.join("manifest.jsonl"))?;
        Ok(Self {
            directory,
            manifest: Mutex::new(manifest),
            labels,
        })
    }

    /// Store exactly the submitted Heard PCM, before transcription or correction.
    pub fn record(&self, pcm: &[i16], mode: &str) -> Result<(), String> {
        if !matches!(mode, "button" | "realtime") {
            return Err("sample mode must be button or realtime".into());
        }
        if pcm.len() > (u32::MAX as usize - 36) / 2 {
            return Err("PCM exceeds WAV size limit".into());
        }
        let mut manifest = self.manifest.lock().map_err(|e| e.to_string())?;
        // create_new is the collision check; no existing sample may be overwritten.
        let id = format!(
            "{}",
            chrono::Utc::now()
                .timestamp_nanos_opt()
                .ok_or("sample timestamp overflow")?
        );
        let audio = format!("{id}.wav");
        let mut row = self.labels.clone();
        row["id"] = id.into();
        row["mode"] = mode.into();
        row["samples"] = pcm.len().into();
        row["duration_ms"] = ((pcm.len() as u64) * 1000 / 16_000).into();
        row["audio"] = audio.clone().into();
        let result = private_file(&self.directory.join(&audio)).and_then(|mut file| {
            file.write_all(&crate::audio::wav_bytes(pcm, 16_000))
                .map_err(|e| e.to_string())
        });
        row["failure"] = match &result {
            Ok(()) if pcm.is_empty() => "empty_pcm".into(),
            Ok(()) if pcm.iter().all(|sample| *sample == 0) => "all_silence".into(),
            Ok(()) => serde_json::Value::Null,
            Err(error) => error.clone().into(),
        };
        serde_json::to_writer(&mut *manifest, &row).map_err(|e| e.to_string())?;
        manifest
            .write_all(b"\n")
            .and_then(|_| manifest.flush())
            .map_err(|e| e.to_string())?;
        result
    }
}

fn private_file(path: &Path) -> Result<File, String> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path).map_err(|e| e.to_string())
}

/// Delete only a tool-created experiment at its original canonical location.
/// Stop the sampling/evaluation processes first; all derived files belong inside this root.
pub fn delete(directory: &Path) -> Result<(), String> {
    for ancestor in directory
        .ancestors()
        .filter(|path| !path.as_os_str().is_empty())
    {
        if fs::symlink_metadata(ancestor)
            .map_err(|e| e.to_string())?
            .file_type()
            .is_symlink()
        {
            return Err("refusing a symlink in experiment path".into());
        }
    }
    if fs::symlink_metadata(directory)
        .map_err(|e| e.to_string())?
        .file_type()
        .is_symlink()
    {
        return Err("refusing a symlink experiment directory".into());
    }
    let root = fs::canonicalize(directory).map_err(|e| e.to_string())?;
    let marker_path = root.join(MARKER);
    if fs::symlink_metadata(&marker_path)
        .map_err(|e| e.to_string())?
        .file_type()
        .is_symlink()
    {
        return Err("refusing a symlink experiment marker".into());
    }
    if directory
        .components()
        .any(|part| matches!(part, std::path::Component::ParentDir))
    {
        return Err("refusing parent traversal in experiment path".into());
    }
    let marked: PathBuf =
        serde_json::from_slice(&fs::read(marker_path).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
    if marked != root {
        return Err("refusing directory without its original experiment marker".into());
    }
    reject_symlinks(&root)?;
    fs::remove_dir_all(root).map_err(|e| e.to_string())
}

fn reject_symlinks(directory: &Path) -> Result<(), String> {
    for entry in fs::read_dir(directory).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let kind = entry.file_type().map_err(|e| e.to_string())?;
        if kind.is_symlink() {
            return Err(
                "refusing experiment containing symlinks; remove links before deletion".into(),
            );
        }
        if kind.is_dir() {
            reject_symlinks(&entry.path())?;
        }
    }
    Ok(())
}
