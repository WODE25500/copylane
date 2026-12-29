use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TransferOptions {
    pub destination: PathBuf,
    pub conflict_policy: ConflictPolicy,
    pub verify: bool,
    pub buffer_size: usize,
}

impl TransferOptions {
    pub fn new(destination: impl Into<PathBuf>) -> Self {
        Self {
            destination: destination.into(),
            conflict_policy: ConflictPolicy::Fail,
            verify: false,
            buffer_size: 4 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConflictPolicy {
    Fail,
    Skip,
    Overwrite,
    Rename,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EntryKind {
    Directory,
    File,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileStamp {
    pub seconds: i64,
    pub nanoseconds: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct PlanEntry {
    pub index: usize,
    pub source: PathBuf,
    pub target: PathBuf,
    pub kind: EntryKind,
    pub size_bytes: u64,
    pub modified: Option<FileStamp>,
    pub action: EntryAction,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum EntryAction {
    Copy,
    Skip { reason: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct TransferPlan {
    pub schema_version: u32,
    pub job_id: String,
    pub sources: Vec<PathBuf>,
    pub destination: PathBuf,
    pub conflict_policy: ConflictPolicy,
    pub verify: bool,
    pub entries: Vec<PlanEntry>,
    pub total_files: u64,
    pub total_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct JobSummary {
    pub job_id: String,
    pub destination: PathBuf,
    pub total_files: u64,
    pub total_bytes: u64,
    pub is_resumed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TransferStatus {
    Completed,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TransferReport {
    pub status: TransferStatus,
    pub job_id: String,
    pub copied_files: u64,
    pub skipped_files: u64,
    pub copied_bytes: u64,
    pub resumed_bytes: u64,
    pub verified_files: u64,
    pub elapsed_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransferEvent {
    JobStarted {
        job_id: String,
        total_files: u64,
        total_bytes: u64,
    },
    FileStarted {
        index: usize,
        source: PathBuf,
        target: PathBuf,
        size_bytes: u64,
        resume_from: u64,
    },
    BytesCopied {
        index: usize,
        target: PathBuf,
        copied_bytes: u64,
        size_bytes: u64,
    },
    FileFinished {
        index: usize,
        target: PathBuf,
        copied_bytes: u64,
        resumed_bytes: u64,
        verified: bool,
    },
    FileSkipped {
        index: usize,
        target: PathBuf,
        reason: String,
    },
}

#[derive(Debug, Clone, Default)]
pub struct CancellationSignal {
    cancelled: Arc<AtomicBool>,
}

impl CancellationSignal {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}
