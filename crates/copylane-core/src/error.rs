use std::io;
use std::path::PathBuf;

use thiserror::Error;

pub type Result<T> = std::result::Result<T, CopyError>;

#[derive(Debug, Error)]
pub enum CopyError {
    #[error("at least one source path is required")]
    NoSources,

    #[error("buffer size must be between 64 KiB and 64 MiB")]
    InvalidBufferSize,

    #[error("filesystem operation `{operation}` failed for {path}: {source}")]
    Io {
        operation: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },

    #[error("source path has no file name: {0}")]
    SourceHasNoFileName(PathBuf),

    #[error("destination {destination} is inside source directory {source_path}")]
    DestinationInsideSource {
        source_path: PathBuf,
        destination: PathBuf,
    },

    #[error("source and target refer to the same path: {0}")]
    SourceEqualsTarget(PathBuf),

    #[error("multiple sources resolve to the same target: {0}")]
    DuplicateTarget(PathBuf),

    #[error("unsupported filesystem entry (links and non-regular files are rejected): {0}")]
    UnsupportedEntry(PathBuf),

    #[error("target conflict: {0}")]
    Conflict(PathBuf),

    #[error("cannot overwrite different target kinds without --conflict rename or skip: {0}")]
    ConflictKindMismatch(PathBuf),

    #[error("copy job manifest is invalid at {path}: {message}")]
    Manifest { path: PathBuf, message: String },

    #[error(
        "verification failed for {target}: source BLAKE3 {source_hash}, target BLAKE3 {target_hash}"
    )]
    VerificationMismatch {
        target: PathBuf,
        source_hash: String,
        target_hash: String,
    },

    #[error("source file changed while it was being copied: {0}")]
    SourceChanged(PathBuf),
}

impl CopyError {
    pub(crate) fn io(operation: &'static str, path: impl Into<PathBuf>, source: io::Error) -> Self {
        Self::Io {
            operation,
            path: path.into(),
            source,
        }
    }
}
