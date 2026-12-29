use std::collections::HashSet;
use std::fs::{self, File, FileTimes, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use walkdir::WalkDir;

use crate::error::{CopyError, Result};
use crate::manifest::{
    EntryState, JobManifest, MANIFEST_SCHEMA_VERSION, manifest_path, read_manifest,
    validate_resume, write_manifest,
};
use crate::model::{
    CancellationSignal, ConflictPolicy, EntryAction, EntryKind, FileStamp, JobSummary, PlanEntry,
    TransferEvent, TransferOptions, TransferPlan, TransferReport, TransferStatus,
};

const MIN_BUFFER_SIZE: usize = 64 * 1024;
const MAX_BUFFER_SIZE: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Serialize)]
struct JobIdentity<'a> {
    sources: &'a [PathBuf],
    destination: &'a Path,
    conflict_policy: ConflictPolicy,
    verify: bool,
}

#[derive(Debug, Clone)]
struct EntryDraft {
    source: PathBuf,
    target: PathBuf,
    kind: EntryKind,
    size_bytes: u64,
    modified: Option<FileStamp>,
}

#[derive(Debug, Clone)]
enum Resolution {
    Copy { target: PathBuf },
    Skip { target: PathBuf, reason: String },
}

pub struct TransferJob {
    manifest_path: PathBuf,
    job_directory: PathBuf,
    manifest: JobManifest,
    is_resumed: bool,
}

impl TransferJob {
    pub fn prepare(sources: &[PathBuf], options: TransferOptions) -> Result<Self> {
        if sources.is_empty() {
            return Err(CopyError::NoSources);
        }
        if !(MIN_BUFFER_SIZE..=MAX_BUFFER_SIZE).contains(&options.buffer_size) {
            return Err(CopyError::InvalidBufferSize);
        }

        let mut canonical_sources = Vec::with_capacity(sources.len());
        for source in sources {
            let symlink_metadata = fs::symlink_metadata(source)
                .map_err(|error| CopyError::io("inspect source entry", source, error))?;
            if symlink_metadata.file_type().is_symlink() {
                return Err(CopyError::UnsupportedEntry(source.clone()));
            }
            canonical_sources.push(
                dunce::canonicalize(source)
                    .map_err(|error| CopyError::io("canonicalize source", source, error))?,
            );
        }
        canonical_sources.sort();

        let prospective_destination = resolve_destination_path(&options.destination)?;
        for source in &canonical_sources {
            let metadata = fs::metadata(source)
                .map_err(|error| CopyError::io("read source metadata", source, error))?;
            if metadata.is_dir() && prospective_destination.starts_with(source) {
                return Err(CopyError::DestinationInsideSource {
                    source_path: source.clone(),
                    destination: prospective_destination,
                });
            }
        }
        fs::create_dir_all(&prospective_destination).map_err(|source| {
            CopyError::io(
                "create destination directory",
                &prospective_destination,
                source,
            )
        })?;
        let destination = dunce::canonicalize(&prospective_destination).map_err(|source| {
            CopyError::io("canonicalize destination", &prospective_destination, source)
        })?;

        let job_id = compute_job_id(
            &canonical_sources,
            &destination,
            options.conflict_policy,
            options.verify,
        )?;
        let job_directory = destination.join(".copylane").join("jobs").join(&job_id);
        let path = manifest_path(&job_directory);
        let backup = path.with_extension("json.bak");

        if path.exists() || backup.exists() {
            ensure_real_directory(&destination, &job_directory)?;
            let mut manifest = read_manifest(&path)?;
            validate_resume(
                &manifest,
                &job_id,
                &canonical_sources,
                &destination,
                options.conflict_policy,
                options.verify,
            )?;
            manifest.buffer_size = options.buffer_size;
            return Ok(Self {
                manifest_path: path,
                job_directory,
                manifest,
                is_resumed: true,
            });
        }

        let plan = build_plan(
            canonical_sources,
            destination,
            options.conflict_policy,
            options.verify,
            job_id,
        )?;
        let states = plan
            .entries
            .iter()
            .map(|entry| match entry.action {
                EntryAction::Skip { .. } => EntryState::Skipped,
                EntryAction::Copy => EntryState::Pending,
            })
            .collect();
        let manifest = JobManifest {
            schema_version: MANIFEST_SCHEMA_VERSION,
            plan,
            buffer_size: options.buffer_size,
            states,
        };
        ensure_real_directory(&manifest.plan.destination, &job_directory)?;
        write_manifest(&path, &manifest)?;
        Ok(Self {
            manifest_path: path,
            job_directory,
            manifest,
            is_resumed: false,
        })
    }

    pub fn summary(&self) -> JobSummary {
        JobSummary {
            job_id: self.manifest.plan.job_id.clone(),
            destination: self.manifest.plan.destination.clone(),
            total_files: self.manifest.plan.total_files,
            total_bytes: self.manifest.plan.total_bytes,
            is_resumed: self.is_resumed,
        }
    }

    pub fn run<F>(
        &mut self,
        cancellation: &CancellationSignal,
        mut progress: F,
    ) -> Result<TransferReport>
    where
        F: FnMut(TransferEvent),
    {
        let started = Instant::now();
        let mut report = TransferReport {
            status: TransferStatus::Completed,
            job_id: self.manifest.plan.job_id.clone(),
            copied_files: 0,
            skipped_files: 0,
            copied_bytes: 0,
            resumed_bytes: 0,
            verified_files: 0,
            elapsed_ms: 0,
        };
        progress(TransferEvent::JobStarted {
            job_id: report.job_id.clone(),
            total_files: self.manifest.plan.total_files,
            total_bytes: self.manifest.plan.total_bytes,
        });

        for index in 0..self.manifest.plan.entries.len() {
            if cancellation.is_cancelled() {
                report.status = TransferStatus::Cancelled;
                report.elapsed_ms = elapsed_millis(started);
                return Ok(report);
            }

            let entry = self.manifest.plan.entries[index].clone();
            let state = self.manifest.states[index].clone();
            if entry.kind == EntryKind::Directory {
                self.process_directory(&entry, state)?;
                continue;
            }

            match self.process_file(&entry, state, cancellation, &mut report, &mut progress)? {
                FileOutcome::Completed => {}
                FileOutcome::Cancelled => {
                    report.status = TransferStatus::Cancelled;
                    report.elapsed_ms = elapsed_millis(started);
                    return Ok(report);
                }
            }
        }

        self.cleanup_completed_job();
        report.elapsed_ms = elapsed_millis(started);
        Ok(report)
    }

    fn process_directory(&mut self, entry: &PlanEntry, state: EntryState) -> Result<()> {
        if state == EntryState::Skipped {
            return Ok(());
        }
        if matches!(state, EntryState::Completed { .. }) && entry.target.is_dir() {
            return Ok(());
        }
        if entry.target.exists() && !entry.target.is_dir() {
            return Err(CopyError::ConflictKindMismatch(entry.target.clone()));
        }
        fs::create_dir_all(&entry.target)
            .map_err(|source| CopyError::io("create target directory", &entry.target, source))?;
        self.manifest.states[entry.index] = EntryState::Completed { verified: false };
        self.persist_manifest()?;
        Ok(())
    }

    fn process_file<F>(
        &mut self,
        entry: &PlanEntry,
        state: EntryState,
        cancellation: &CancellationSignal,
        report: &mut TransferReport,
        progress: &mut F,
    ) -> Result<FileOutcome>
    where
        F: FnMut(TransferEvent),
    {
        if state == EntryState::Skipped {
            report.skipped_files += 1;
            progress(TransferEvent::FileSkipped {
                index: entry.index,
                target: entry.target.clone(),
                reason: "destination already exists".to_owned(),
            });
            return Ok(FileOutcome::Completed);
        }

        if let EntryState::Completed { verified: _ } = state {
            if entry.target.is_file() {
                report.skipped_files += 1;
                progress(TransferEvent::FileSkipped {
                    index: entry.index,
                    target: entry.target.clone(),
                    reason: "already completed".to_owned(),
                });
                return Ok(FileOutcome::Completed);
            }
            self.manifest.states[entry.index] = EntryState::Pending;
            self.persist_manifest()?;
        }

        if let EntryState::Committing {
            had_existing_target,
            verified,
        } = self.manifest.states[entry.index]
        {
            if self.recover_commit(entry, had_existing_target)? {
                self.manifest.states[entry.index] = EntryState::Completed { verified };
                self.persist_manifest()?;
                let backup = self.backup_path(entry.index);
                if backup.exists() {
                    fs::remove_file(&backup).map_err(|error| {
                        CopyError::io("remove recovered backup", &backup, error)
                    })?;
                }
                report.skipped_files += 1;
                progress(TransferEvent::FileSkipped {
                    index: entry.index,
                    target: entry.target.clone(),
                    reason: "completed during previous commit".to_owned(),
                });
                return Ok(FileOutcome::Completed);
            }
            self.manifest.states[entry.index] = EntryState::Pending;
            self.persist_manifest()?;
        }

        self.refresh_source_metadata(entry.index)?;
        let entry = self.manifest.plan.entries[entry.index].clone();
        if entry.target.exists() && !entry.target.is_file() {
            return Err(CopyError::ConflictKindMismatch(entry.target));
        }
        let partial = self.partial_path(entry.index);
        let backup = self.backup_path(entry.index);
        if let Some(parent) = partial.parent() {
            ensure_real_directory(&self.manifest.plan.destination, parent)?;
        }
        if let Some(parent) = entry.target.parent() {
            ensure_real_directory(&self.manifest.plan.destination, parent)?;
        }

        let resume_from = partial_length(&partial, entry.size_bytes)?;
        progress(TransferEvent::FileStarted {
            index: entry.index,
            source: entry.source.clone(),
            target: entry.target.clone(),
            size_bytes: entry.size_bytes,
            resume_from,
        });

        let mut source_file = File::open(&entry.source)
            .map_err(|error| CopyError::io("open source file", &entry.source, error))?;
        source_file
            .seek(SeekFrom::Start(resume_from))
            .map_err(|error| CopyError::io("seek source file", &entry.source, error))?;
        let mut partial_file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&partial)
            .map_err(|error| CopyError::io("open partial file", &partial, error))?;
        partial_file
            .set_len(resume_from)
            .map_err(|error| CopyError::io("truncate partial file", &partial, error))?;
        partial_file
            .seek(SeekFrom::Start(resume_from))
            .map_err(|error| CopyError::io("seek partial file", &partial, error))?;

        let buffer_size = self.manifest.buffer_size;
        let mut buffer = vec![0_u8; buffer_size];
        let mut copied_this_run = 0_u64;
        let mut total_position = resume_from;
        loop {
            if cancellation.is_cancelled() {
                partial_file
                    .sync_data()
                    .map_err(|error| CopyError::io("flush partial file", &partial, error))?;
                return Ok(FileOutcome::Cancelled);
            }
            let read = source_file
                .read(&mut buffer)
                .map_err(|error| CopyError::io("read source file", &entry.source, error))?;
            if read == 0 {
                break;
            }
            partial_file
                .write_all(&buffer[..read])
                .map_err(|error| CopyError::io("write partial file", &partial, error))?;
            copied_this_run += read as u64;
            total_position += read as u64;
            progress(TransferEvent::BytesCopied {
                index: entry.index,
                target: entry.target.clone(),
                copied_bytes: total_position,
                size_bytes: entry.size_bytes,
            });
        }
        if cancellation.is_cancelled() {
            partial_file
                .sync_data()
                .map_err(|error| CopyError::io("flush partial file", &partial, error))?;
            return Ok(FileOutcome::Cancelled);
        }
        partial_file
            .sync_all()
            .map_err(|error| CopyError::io("flush partial file", &partial, error))?;
        drop(partial_file);
        if cancellation.is_cancelled() {
            return Ok(FileOutcome::Cancelled);
        }

        let current_metadata = fs::metadata(&entry.source)
            .map_err(|error| CopyError::io("recheck source metadata", &entry.source, error))?;
        let current_modified = current_metadata
            .modified()
            .ok()
            .and_then(system_time_to_stamp);
        if current_metadata.len() != entry.size_bytes || current_modified != entry.modified {
            let _ = fs::remove_file(&partial);
            return Err(CopyError::SourceChanged(entry.source));
        }

        let verified = if self.manifest.plan.verify {
            match verify_files(
                &entry.source,
                &partial,
                &entry.target,
                buffer_size,
                cancellation,
            )? {
                Some(verified) => verified,
                None => return Ok(FileOutcome::Cancelled),
            }
        } else {
            false
        };
        if let Some(stamp) = &entry.modified {
            let modified = UNIX_EPOCH
                + std::time::Duration::new(
                    u64::try_from(stamp.seconds).unwrap_or(0),
                    stamp.nanoseconds,
                );
            let file = OpenOptions::new()
                .write(true)
                .open(&partial)
                .map_err(|error| {
                    CopyError::io("open partial to restore timestamp", &partial, error)
                })?;
            file.set_times(FileTimes::new().set_modified(modified))
                .map_err(|error| {
                    CopyError::io("restore file modification time", &partial, error)
                })?;
        }
        if cancellation.is_cancelled() {
            return Ok(FileOutcome::Cancelled);
        }

        let had_existing_target = entry.target.exists();
        self.manifest.states[entry.index] = EntryState::Committing {
            had_existing_target,
            verified,
        };
        self.persist_manifest()?;
        self.commit_partial(&entry, &partial, &backup, had_existing_target)?;

        self.manifest.states[entry.index] = EntryState::Completed { verified };
        self.persist_manifest()?;
        if backup.exists() {
            fs::remove_file(&backup)
                .map_err(|error| CopyError::io("remove verified target backup", &backup, error))?;
        }

        report.copied_files += 1;
        report.copied_bytes += copied_this_run;
        report.resumed_bytes += resume_from;
        if verified {
            report.verified_files += 1;
        }
        progress(TransferEvent::FileFinished {
            index: entry.index,
            target: entry.target,
            copied_bytes: copied_this_run,
            resumed_bytes: resume_from,
            verified,
        });
        Ok(FileOutcome::Completed)
    }

    fn recover_commit(&self, entry: &PlanEntry, had_existing_target: bool) -> Result<bool> {
        let partial = self.partial_path(entry.index);
        let backup = self.backup_path(entry.index);

        if !had_existing_target && entry.target.exists() {
            return Ok(true);
        }
        if had_existing_target && backup.exists() && entry.target.exists() {
            return Ok(true);
        }
        if !partial.exists() {
            return Err(CopyError::Manifest {
                path: self.manifest_path.clone(),
                message: format!(
                    "entry {} is marked committing but neither its partial nor a recoverable target exists",
                    entry.index
                ),
            });
        }
        if entry.target.exists() {
            if backup.exists() {
                return Ok(true);
            }
            if let Some(parent) = backup.parent() {
                ensure_real_directory(&self.manifest.plan.destination, parent)?;
            }
            fs::rename(&entry.target, &backup).map_err(|source| {
                CopyError::io(
                    "backup existing target during recovery",
                    &entry.target,
                    source,
                )
            })?;
        }
        fs::rename(&partial, &entry.target).map_err(|source| {
            if backup.exists() && !entry.target.exists() {
                let _ = fs::rename(&backup, &entry.target);
            }
            CopyError::io("commit partial during recovery", &entry.target, source)
        })?;
        if backup.exists() {
            fs::remove_file(&backup)
                .map_err(|source| CopyError::io("remove recovery backup", &backup, source))?;
        }
        Ok(true)
    }

    fn commit_partial(
        &self,
        entry: &PlanEntry,
        partial: &Path,
        backup: &Path,
        had_existing_target: bool,
    ) -> Result<()> {
        if had_existing_target {
            if let Some(parent) = backup.parent() {
                ensure_real_directory(&self.manifest.plan.destination, parent)?;
            }
            fs::rename(&entry.target, backup)
                .map_err(|source| CopyError::io("backup existing target", &entry.target, source))?;
        }
        if let Err(source) = fs::rename(partial, &entry.target) {
            if had_existing_target && backup.exists() && !entry.target.exists() {
                let _ = fs::rename(backup, &entry.target);
            }
            return Err(CopyError::io(
                "commit completed file",
                &entry.target,
                source,
            ));
        }
        Ok(())
    }

    fn refresh_source_metadata(&mut self, index: usize) -> Result<()> {
        let entry = self.manifest.plan.entries[index].clone();
        let metadata = fs::metadata(&entry.source)
            .map_err(|error| CopyError::io("read source metadata", &entry.source, error))?;
        let size_bytes = metadata.len();
        let modified = metadata.modified().ok().and_then(system_time_to_stamp);
        if size_bytes != entry.size_bytes || modified != entry.modified {
            let previous_size = self.manifest.plan.entries[index].size_bytes;
            self.manifest.plan.entries[index].size_bytes = size_bytes;
            self.manifest.plan.entries[index].modified = modified;
            if size_bytes >= previous_size {
                self.manifest.plan.total_bytes += size_bytes - previous_size;
            } else {
                self.manifest.plan.total_bytes -= previous_size - size_bytes;
            }
            let partial = self.partial_path(index);
            if partial.exists() {
                fs::remove_file(&partial)
                    .map_err(|error| CopyError::io("discard stale partial", &partial, error))?;
            }
            self.persist_manifest()?;
        }
        Ok(())
    }

    fn persist_manifest(&self) -> Result<()> {
        ensure_real_directory(
            &self.manifest.plan.destination,
            self.manifest_path
                .parent()
                .ok_or_else(|| CopyError::Conflict(self.manifest_path.clone()))?,
        )?;
        write_manifest(&self.manifest_path, &self.manifest)
    }

    fn partial_path(&self, index: usize) -> PathBuf {
        self.job_directory
            .join("partials")
            .join(format!("{index}.part"))
    }

    fn backup_path(&self, index: usize) -> PathBuf {
        self.job_directory
            .join("backups")
            .join(format!("{index}.bak"))
    }

    fn cleanup_completed_job(&self) {
        if self.manifest.states.iter().all(|state| state.is_terminal()) {
            let _ = fs::remove_dir_all(&self.job_directory);
            if let Some(jobs_directory) = self.job_directory.parent() {
                let _ = fs::remove_dir(jobs_directory);
                if let Some(root) = jobs_directory.parent() {
                    let _ = fs::remove_dir(root);
                }
            }
        }
    }
}

enum FileOutcome {
    Completed,
    Cancelled,
}

fn ensure_real_directory(base: &Path, target: &Path) -> Result<()> {
    let relative = target
        .strip_prefix(base)
        .map_err(|_| CopyError::Conflict(target.to_path_buf()))?;
    let mut current = base.to_path_buf();
    for component in relative.components() {
        let std::path::Component::Normal(name) = component else {
            continue;
        };
        current.push(name);
        match fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(CopyError::UnsupportedEntry(current));
            }
            Ok(metadata) if !metadata.file_type().is_dir() => {
                return Err(CopyError::ConflictKindMismatch(current));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                fs::create_dir(&current)
                    .map_err(|source| CopyError::io("create directory", &current, source))?;
            }
            Err(source) => {
                return Err(CopyError::io("inspect directory", &current, source));
            }
        }
    }
    Ok(())
}

fn resolve_destination_path(path: &Path) -> Result<PathBuf> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|error| CopyError::io("read current directory", ".", error))?
            .join(path)
    };
    if absolute.exists() {
        return dunce::canonicalize(&absolute)
            .map_err(|error| CopyError::io("canonicalize destination", &absolute, error));
    }

    let mut missing = Vec::new();
    let mut existing = absolute.as_path();
    while !existing.exists() {
        let name = existing
            .file_name()
            .ok_or_else(|| CopyError::Conflict(absolute.clone()))?;
        missing.push(name.to_os_string());
        existing = existing
            .parent()
            .ok_or_else(|| CopyError::Conflict(absolute.clone()))?;
    }
    let mut resolved = dunce::canonicalize(existing)
        .map_err(|error| CopyError::io("canonicalize destination ancestor", existing, error))?;
    for component in missing.into_iter().rev() {
        resolved.push(component);
    }
    Ok(resolved)
}

fn compute_job_id(
    sources: &[PathBuf],
    destination: &Path,
    conflict_policy: ConflictPolicy,
    verify: bool,
) -> Result<String> {
    let identity = JobIdentity {
        sources,
        destination,
        conflict_policy,
        verify,
    };
    let bytes = serde_json::to_vec(&identity).map_err(|error| CopyError::Manifest {
        path: destination.to_path_buf(),
        message: format!("cannot serialize job identity: {error}"),
    })?;
    Ok(blake3::hash(&bytes).to_hex().to_string())
}

fn build_plan(
    sources: Vec<PathBuf>,
    destination: PathBuf,
    conflict_policy: ConflictPolicy,
    verify: bool,
    job_id: String,
) -> Result<TransferPlan> {
    let mut drafts = Vec::new();
    for source in &sources {
        let metadata = fs::metadata(source)
            .map_err(|error| CopyError::io("read source metadata", source, error))?;
        if metadata.is_dir() && destination.starts_with(source) {
            return Err(CopyError::DestinationInsideSource {
                source_path: source.clone(),
                destination: destination.clone(),
            });
        }
        let name = source
            .file_name()
            .ok_or_else(|| CopyError::SourceHasNoFileName(source.clone()))?;
        let root_target = destination.join(name);
        for entry in WalkDir::new(source).follow_links(false) {
            let entry = entry.map_err(|error| {
                let path = error
                    .path()
                    .map(Path::to_path_buf)
                    .unwrap_or_else(|| source.clone());
                CopyError::io(
                    "walk source tree",
                    path,
                    error
                        .into_io_error()
                        .unwrap_or_else(|| std::io::Error::other("walkdir error")),
                )
            })?;
            let file_type = entry.file_type();
            if !file_type.is_dir() && !file_type.is_file() {
                return Err(CopyError::UnsupportedEntry(entry.path().to_path_buf()));
            }
            let relative = entry.path().strip_prefix(source).map_err(|error| {
                CopyError::io(
                    "compute relative source path",
                    entry.path(),
                    std::io::Error::other(error),
                )
            })?;
            let target = if relative.as_os_str().is_empty() {
                root_target.clone()
            } else {
                root_target.join(relative)
            };
            if target == *source || entry.path() == target {
                return Err(CopyError::SourceEqualsTarget(source.clone()));
            }
            let entry_metadata = entry.metadata().map_err(|error| {
                CopyError::io(
                    "read source entry metadata",
                    entry.path(),
                    error
                        .into_io_error()
                        .unwrap_or_else(|| std::io::Error::other("metadata error")),
                )
            })?;
            let kind = if file_type.is_dir() {
                EntryKind::Directory
            } else {
                EntryKind::File
            };
            drafts.push(EntryDraft {
                source: entry.path().to_path_buf(),
                target,
                kind,
                size_bytes: if kind == EntryKind::File {
                    entry_metadata.len()
                } else {
                    0
                },
                modified: if kind == EntryKind::File {
                    entry_metadata
                        .modified()
                        .ok()
                        .and_then(system_time_to_stamp)
                } else {
                    None
                },
            });
        }
    }
    drafts.sort_by_key(|left| target_key(&left.target));
    let mut used_targets = HashSet::new();
    let mut entries = Vec::with_capacity(drafts.len());
    let mut total_files = 0_u64;
    let mut total_bytes = 0_u64;
    let mut directory_redirects: Vec<(PathBuf, PathBuf)> = Vec::new();
    let mut directory_skips: Vec<(PathBuf, String)> = Vec::new();

    for (index, mut draft) in drafts.into_iter().enumerate() {
        if draft.kind == EntryKind::File {
            total_files += 1;
        }
        if let Some((old_prefix, new_prefix)) =
            most_specific_redirect(&draft.target, &directory_redirects)
        {
            let suffix = draft.target.strip_prefix(old_prefix).map_err(|error| {
                CopyError::io(
                    "rebase target below redirected directory",
                    &draft.target,
                    std::io::Error::other(error),
                )
            })?;
            draft.target = new_prefix.join(suffix);
        }
        if let Some((_, reason)) = most_specific_skip(&draft.target, &directory_skips) {
            used_targets.insert(target_key(&draft.target));
            entries.push(PlanEntry {
                index,
                source: draft.source,
                target: draft.target,
                kind: draft.kind,
                size_bytes: draft.size_bytes,
                modified: draft.modified,
                action: EntryAction::Skip {
                    reason: reason.clone(),
                },
            });
            continue;
        }

        let planned_target = draft.target.clone();
        let resolution = resolve_conflict(&draft, conflict_policy, &mut used_targets)?;
        if draft.kind == EntryKind::Directory {
            match &resolution {
                Resolution::Copy { target } if target != &planned_target => {
                    directory_redirects.push((planned_target, target.clone()));
                }
                Resolution::Skip { reason, .. } => {
                    directory_skips.push((planned_target, reason.clone()));
                }
                _ => {}
            }
        }
        match resolution {
            Resolution::Copy { target } => {
                if draft.kind == EntryKind::File {
                    total_bytes += draft.size_bytes;
                }
                entries.push(PlanEntry {
                    index,
                    source: draft.source,
                    target,
                    kind: draft.kind,
                    size_bytes: draft.size_bytes,
                    modified: draft.modified,
                    action: EntryAction::Copy,
                });
            }
            Resolution::Skip { target, reason } => entries.push(PlanEntry {
                index,
                source: draft.source,
                target,
                kind: draft.kind,
                size_bytes: draft.size_bytes,
                modified: draft.modified,
                action: EntryAction::Skip { reason },
            }),
        }
    }

    Ok(TransferPlan {
        schema_version: MANIFEST_SCHEMA_VERSION,
        job_id,
        sources,
        destination,
        conflict_policy,
        verify,
        entries,
        total_files,
        total_bytes,
    })
}

fn most_specific_redirect<'a>(
    target: &Path,
    redirects: &'a [(PathBuf, PathBuf)],
) -> Option<(&'a Path, &'a Path)> {
    redirects
        .iter()
        .filter(|(old_prefix, _)| target.starts_with(old_prefix))
        .max_by_key(|(old_prefix, _)| old_prefix.components().count())
        .map(|(old_prefix, new_prefix)| (old_prefix.as_path(), new_prefix.as_path()))
}

fn most_specific_skip<'a>(
    target: &Path,
    skips: &'a [(PathBuf, String)],
) -> Option<(&'a Path, &'a String)> {
    skips
        .iter()
        .filter(|(prefix, _)| target.starts_with(prefix))
        .max_by_key(|(prefix, _)| prefix.components().count())
        .map(|(prefix, reason)| (prefix.as_path(), reason))
}

fn resolve_conflict(
    draft: &EntryDraft,
    policy: ConflictPolicy,
    used_targets: &mut HashSet<String>,
) -> Result<Resolution> {
    let mut target = draft.target.clone();
    let key = target_key(&target);
    if used_targets.contains(&key) {
        if policy == ConflictPolicy::Rename {
            target = unique_target(&target, draft.kind, used_targets);
        } else {
            return Err(CopyError::DuplicateTarget(target));
        }
    }

    let exists = target.exists();
    let is_directory = draft.kind == EntryKind::Directory;
    if exists && !is_directory && target.is_dir() {
        return resolve_kind_mismatch(draft.kind, target, policy, used_targets);
    }
    if exists && is_directory && !target.is_dir() {
        return resolve_kind_mismatch(draft.kind, target, policy, used_targets);
    }

    let resolution = if exists && !is_directory {
        match policy {
            ConflictPolicy::Fail => return Err(CopyError::Conflict(target)),
            ConflictPolicy::Skip => Resolution::Skip {
                target,
                reason: "destination already exists".to_owned(),
            },
            ConflictPolicy::Overwrite => Resolution::Copy { target },
            ConflictPolicy::Rename => {
                let renamed = unique_target(&target, draft.kind, used_targets);
                Resolution::Copy { target: renamed }
            }
        }
    } else {
        Resolution::Copy { target }
    };
    used_targets.insert(target_key(match &resolution {
        Resolution::Copy { target } | Resolution::Skip { target, .. } => target,
    }));
    Ok(resolution)
}

fn resolve_kind_mismatch(
    kind: EntryKind,
    target: PathBuf,
    policy: ConflictPolicy,
    used_targets: &mut HashSet<String>,
) -> Result<Resolution> {
    match policy {
        ConflictPolicy::Skip => {
            used_targets.insert(target_key(&target));
            Ok(Resolution::Skip {
                target,
                reason: "destination has a different filesystem kind".to_owned(),
            })
        }
        ConflictPolicy::Rename => {
            let renamed = unique_target(&target, kind, used_targets);
            used_targets.insert(target_key(&renamed));
            Ok(Resolution::Copy { target: renamed })
        }
        ConflictPolicy::Fail | ConflictPolicy::Overwrite => {
            Err(CopyError::ConflictKindMismatch(target))
        }
    }
}

fn unique_target(target: &Path, kind: EntryKind, used_targets: &HashSet<String>) -> PathBuf {
    let parent = target.parent().unwrap_or_else(|| Path::new(""));
    let original_name = target
        .file_name()
        .map(|value| value.to_string_lossy().into_owned())
        .unwrap_or_else(|| "item".to_owned());
    let (stem, extension) = if kind == EntryKind::File {
        match target.file_stem().and_then(|value| value.to_str()) {
            Some(stem) if !stem.is_empty() => (
                stem.to_owned(),
                target
                    .extension()
                    .and_then(|value| value.to_str())
                    .map(|value| format!(".{value}"))
                    .unwrap_or_default(),
            ),
            _ => (original_name.clone(), String::new()),
        }
    } else {
        (original_name, String::new())
    };

    let mut sequence = 1_u64;
    loop {
        let candidate = parent.join(format!("{stem} ({sequence}){extension}"));
        if !candidate.exists() && !used_targets.contains(&target_key(&candidate)) {
            return candidate;
        }
        sequence += 1;
    }
}

fn partial_length(path: &Path, source_size: u64) -> Result<u64> {
    if !path.exists() {
        return Ok(0);
    }
    if !path.is_file() {
        return Err(CopyError::Conflict(path.to_path_buf()));
    }
    let length = fs::metadata(path)
        .map_err(|error| CopyError::io("read partial metadata", path, error))?
        .len();
    if length > source_size {
        fs::remove_file(path)
            .map_err(|error| CopyError::io("discard oversized partial", path, error))?;
        Ok(0)
    } else {
        Ok(length)
    }
}

fn verify_files(
    source: &Path,
    target: &Path,
    display_target: &Path,
    buffer_size: usize,
    cancellation: &CancellationSignal,
) -> Result<Option<bool>> {
    let Some(source_hash) = hash_file(source, buffer_size, cancellation)? else {
        return Ok(None);
    };
    let Some(target_hash) = hash_file(target, buffer_size, cancellation)? else {
        return Ok(None);
    };
    if source_hash != target_hash {
        let source_hex = source_hash.to_hex().to_string();
        let target_hex = target_hash.to_hex().to_string();
        let _ = fs::remove_file(target);
        return Err(CopyError::VerificationMismatch {
            target: display_target.to_path_buf(),
            source_hash: source_hex,
            target_hash: target_hex,
        });
    }
    Ok(Some(true))
}

fn hash_file(
    path: &Path,
    buffer_size: usize,
    cancellation: &CancellationSignal,
) -> Result<Option<blake3::Hash>> {
    let mut file =
        File::open(path).map_err(|error| CopyError::io("open file for hashing", path, error))?;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0_u8; buffer_size.min(1024 * 1024)];
    loop {
        if cancellation.is_cancelled() {
            return Ok(None);
        }
        let read = file
            .read(&mut buffer)
            .map_err(|error| CopyError::io("read file for hashing", path, error))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(Some(hasher.finalize()))
}

fn target_key(path: &Path) -> String {
    let value = path.to_string_lossy();
    if cfg!(windows) {
        value.replace('/', "\\").to_lowercase()
    } else {
        value.into_owned()
    }
}

fn system_time_to_stamp(time: SystemTime) -> Option<FileStamp> {
    let duration = time.duration_since(UNIX_EPOCH).ok()?;
    Some(FileStamp {
        seconds: i64::try_from(duration.as_secs()).ok()?,
        nanoseconds: duration.subsec_nanos(),
    })
}

fn elapsed_millis(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use std::fs::{self, OpenOptions};
    use std::time::{Duration, UNIX_EPOCH};

    use tempfile::tempdir;

    use super::{TransferJob, TransferOptions};
    use crate::error::CopyError;
    use crate::model::{CancellationSignal, ConflictPolicy, TransferEvent, TransferStatus};

    fn options(
        destination: &std::path::Path,
        conflict_policy: ConflictPolicy,
        verify: bool,
    ) -> TransferOptions {
        TransferOptions {
            destination: destination.to_path_buf(),
            conflict_policy,
            verify,
            buffer_size: 64 * 1024,
        }
    }

    #[test]
    fn copies_directory_verifies_and_preserves_file_metadata() {
        let workspace = tempdir().expect("temporary workspace");
        let source = workspace.path().join("show");
        fs::create_dir_all(source.join("empty")).expect("create empty directory");
        fs::create_dir_all(source.join("中文")).expect("create Chinese directory");
        let video = source.join("intro.mov");
        fs::write(&video, vec![7_u8; 300_000]).expect("write video fixture");
        fs::write(source.join("中文").join("说明.txt"), "素材说明").expect("write text fixture");
        fs::write(source.join("zero.bin"), []).expect("write empty file");

        let modified = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let handle = OpenOptions::new()
            .write(true)
            .open(&video)
            .expect("open video fixture");
        handle
            .set_times(std::fs::FileTimes::new().set_modified(modified))
            .expect("set fixture modification time");

        let destination = workspace.path().join("destination");
        let mut job = TransferJob::prepare(
            std::slice::from_ref(&source),
            options(&destination, ConflictPolicy::Fail, true),
        )
        .expect("prepare job");
        assert_eq!(job.summary().total_files, 3);

        let report = job
            .run(&CancellationSignal::new(), |_| {})
            .expect("copy directory");
        assert_eq!(report.status, TransferStatus::Completed);
        assert_eq!(report.copied_files, 3);
        assert_eq!(report.verified_files, 3);

        let copied_root = destination.join("show");
        assert!(copied_root.join("empty").is_dir());
        assert_eq!(
            fs::read(copied_root.join("intro.mov")).expect("read copied video"),
            fs::read(&video).expect("read source video")
        );
        assert_eq!(
            fs::metadata(copied_root.join("intro.mov"))
                .expect("copied metadata")
                .modified()
                .expect("copied modification time"),
            modified
        );
        assert_eq!(
            fs::read_to_string(copied_root.join("中文").join("说明.txt"))
                .expect("read copied text"),
            "素材说明"
        );
        assert!(!destination.join(".copylane").exists());
    }

    #[test]
    fn resumes_after_cooperative_cancellation() {
        let workspace = tempdir().expect("temporary workspace");
        let source = workspace.path().join("large.bin");
        let content: Vec<u8> = (0..400_000).map(|value| (value % 251) as u8).collect();
        fs::write(&source, &content).expect("write large file");
        let destination = workspace.path().join("destination");
        let transfer_options = options(&destination, ConflictPolicy::Fail, true);
        let sources = vec![source.clone()];

        let mut first_job =
            TransferJob::prepare(&sources, transfer_options.clone()).expect("prepare first job");
        let cancellation = CancellationSignal::new();
        let cancel_after_first_chunk = cancellation.clone();
        let first_report = first_job
            .run(&cancellation, |event| {
                if matches!(event, TransferEvent::BytesCopied { .. }) {
                    cancel_after_first_chunk.cancel();
                }
            })
            .expect("cancel first run");
        assert_eq!(first_report.status, TransferStatus::Cancelled);
        assert!(!destination.join("large.bin").exists());
        assert!(destination.join(".copylane").exists());

        let mut resumed_job =
            TransferJob::prepare(&sources, transfer_options).expect("prepare resumed job");
        assert!(resumed_job.summary().is_resumed);
        let second_report = resumed_job
            .run(&CancellationSignal::new(), |_| {})
            .expect("resume job");
        assert_eq!(second_report.status, TransferStatus::Completed);
        assert!(second_report.resumed_bytes >= 64 * 1024);
        assert_eq!(second_report.copied_files, 1);
        assert_eq!(second_report.verified_files, 1);
        assert_eq!(
            fs::read(destination.join("large.bin")).expect("read resumed target"),
            content
        );
    }

    #[test]
    fn fail_policy_leaves_existing_target_untouched() {
        let workspace = tempdir().expect("temporary workspace");
        let source = workspace.path().join("file.txt");
        fs::write(&source, "new").expect("write source");
        let destination = workspace.path().join("destination");
        fs::create_dir_all(&destination).expect("create destination");
        fs::write(destination.join("file.txt"), "old").expect("write existing target");

        let result = TransferJob::prepare(
            std::slice::from_ref(&source),
            options(&destination, ConflictPolicy::Fail, false),
        );
        assert!(matches!(result, Err(CopyError::Conflict(_))));
        assert_eq!(
            fs::read_to_string(destination.join("file.txt")).expect("read existing target"),
            "old"
        );
    }

    #[test]
    fn skip_policy_keeps_existing_target() {
        let workspace = tempdir().expect("temporary workspace");
        let source = workspace.path().join("file.txt");
        fs::write(&source, "new").expect("write source");
        let destination = workspace.path().join("destination");
        fs::create_dir_all(&destination).expect("create destination");
        fs::write(destination.join("file.txt"), "old").expect("write existing target");

        let mut job = TransferJob::prepare(
            std::slice::from_ref(&source),
            options(&destination, ConflictPolicy::Skip, false),
        )
        .expect("prepare skip job");
        let report = job
            .run(&CancellationSignal::new(), |_| {})
            .expect("run skip job");
        assert_eq!(report.copied_files, 0);
        assert_eq!(report.skipped_files, 1);
        assert_eq!(
            fs::read_to_string(destination.join("file.txt")).expect("read existing target"),
            "old"
        );
    }

    #[test]
    fn overwrite_policy_replaces_target_without_leaving_backup() {
        let workspace = tempdir().expect("temporary workspace");
        let source = workspace.path().join("file.txt");
        fs::write(&source, "new").expect("write source");
        let destination = workspace.path().join("destination");
        fs::create_dir_all(&destination).expect("create destination");
        fs::write(destination.join("file.txt"), "old").expect("write existing target");

        let mut job = TransferJob::prepare(
            std::slice::from_ref(&source),
            options(&destination, ConflictPolicy::Overwrite, true),
        )
        .expect("prepare overwrite job");
        let report = job
            .run(&CancellationSignal::new(), |_| {})
            .expect("run overwrite job");
        assert_eq!(report.copied_files, 1);
        assert_eq!(report.verified_files, 1);
        assert_eq!(
            fs::read_to_string(destination.join("file.txt")).expect("read overwritten target"),
            "new"
        );
        assert!(!destination.join(".copylane").exists());
    }

    #[test]
    fn rename_policy_resolves_existing_and_planned_duplicates() {
        let workspace = tempdir().expect("temporary workspace");
        let first_directory = workspace.path().join("first");
        let second_directory = workspace.path().join("second");
        fs::create_dir_all(&first_directory).expect("create first source directory");
        fs::create_dir_all(&second_directory).expect("create second source directory");
        let first = first_directory.join("same.txt");
        let second = second_directory.join("same.txt");
        fs::write(&first, "first").expect("write first source");
        fs::write(&second, "second").expect("write second source");
        let destination = workspace.path().join("destination");
        fs::create_dir_all(&destination).expect("create destination");
        fs::write(destination.join("same.txt"), "existing").expect("write existing target");

        let mut job = TransferJob::prepare(
            &[first, second],
            options(&destination, ConflictPolicy::Rename, false),
        )
        .expect("prepare rename job");
        let report = job
            .run(&CancellationSignal::new(), |_| {})
            .expect("run rename job");
        assert_eq!(report.copied_files, 2);
        assert_eq!(
            fs::read_to_string(destination.join("same.txt")).expect("read existing target"),
            "existing"
        );
        assert!(destination.join("same (1).txt").is_file());
        assert!(destination.join("same (2).txt").is_file());
    }

    #[test]
    fn directory_kind_mismatch_skips_or_renames_the_whole_subtree() {
        let workspace = tempdir().expect("temporary workspace");
        let source = workspace.path().join("show");
        fs::create_dir_all(source.join("nested")).expect("create source tree");
        fs::write(source.join("nested").join("clip.txt"), "clip").expect("write source file");

        let skip_destination = workspace.path().join("skip-destination");
        fs::create_dir_all(&skip_destination).expect("create skip destination");
        fs::write(skip_destination.join("show"), "conflicting file")
            .expect("write conflicting target");
        let mut skip_job = TransferJob::prepare(
            std::slice::from_ref(&source),
            options(&skip_destination, ConflictPolicy::Skip, false),
        )
        .expect("prepare subtree skip");
        let skip_report = skip_job
            .run(&CancellationSignal::new(), |_| {})
            .expect("run subtree skip");
        assert_eq!(skip_report.copied_files, 0);
        assert_eq!(skip_report.skipped_files, 1);
        assert_eq!(
            fs::read_to_string(skip_destination.join("show")).expect("read conflicting file"),
            "conflicting file"
        );

        let rename_destination = workspace.path().join("rename-destination");
        fs::create_dir_all(&rename_destination).expect("create rename destination");
        fs::write(rename_destination.join("show"), "conflicting file")
            .expect("write conflicting target");
        let mut rename_job = TransferJob::prepare(
            std::slice::from_ref(&source),
            options(&rename_destination, ConflictPolicy::Rename, true),
        )
        .expect("prepare subtree rename");
        let rename_report = rename_job
            .run(&CancellationSignal::new(), |_| {})
            .expect("run subtree rename");
        assert_eq!(rename_report.copied_files, 1);
        assert_eq!(rename_report.verified_files, 1);
        assert_eq!(
            fs::read_to_string(
                rename_destination
                    .join("show (1)")
                    .join("nested")
                    .join("clip.txt")
            )
            .expect("read renamed subtree"),
            "clip"
        );
    }

    #[test]
    fn rejects_destination_inside_source_without_creating_it() {
        let workspace = tempdir().expect("temporary workspace");
        let source = workspace.path().join("source");
        fs::create_dir_all(&source).expect("create source directory");
        fs::write(source.join("file.txt"), "content").expect("write source file");
        let destination = source.join("nested").join("destination");

        let result = TransferJob::prepare(
            std::slice::from_ref(&source),
            options(&destination, ConflictPolicy::Fail, false),
        );
        assert!(matches!(
            result,
            Err(CopyError::DestinationInsideSource { .. })
        ));
        assert!(!destination.exists());
    }

    #[test]
    fn recovers_a_commit_interrupted_before_target_replacement() {
        let workspace = tempdir().expect("temporary workspace");
        let source = workspace.path().join("file.bin");
        let bytes: Vec<u8> = (0..200_000).map(|value| (value % 241) as u8).collect();
        fs::write(&source, &bytes).expect("write source");
        let destination = workspace.path().join("destination");
        fs::create_dir_all(&destination).expect("create destination");
        fs::write(destination.join("file.bin"), "old target").expect("write existing target");
        let transfer_options = options(&destination, ConflictPolicy::Overwrite, false);
        let sources = vec![source];

        let mut first_job =
            TransferJob::prepare(&sources, transfer_options.clone()).expect("prepare first job");
        let cancellation = CancellationSignal::new();
        let cancel_after_tail = cancellation.clone();
        first_job
            .run(&cancellation, |event| {
                if let TransferEvent::BytesCopied {
                    copied_bytes,
                    size_bytes,
                    ..
                } = event
                    && copied_bytes == size_bytes
                {
                    cancel_after_tail.cancel();
                }
            })
            .expect("copy complete partial");
        assert_eq!(
            fs::read_to_string(destination.join("file.bin")).expect("read old target"),
            "old target"
        );

        first_job.manifest.states[0] = super::EntryState::Committing {
            had_existing_target: true,
            verified: false,
        };
        first_job
            .persist_manifest()
            .expect("persist simulated interrupted commit");

        let mut resumed_job =
            TransferJob::prepare(&sources, transfer_options).expect("prepare recovery job");
        let report = resumed_job
            .run(&CancellationSignal::new(), |_| {})
            .expect("recover interrupted commit");
        assert_eq!(report.status, TransferStatus::Completed);
        assert_eq!(
            fs::read(destination.join("file.bin")).expect("read recovered target"),
            bytes
        );
        assert!(!destination.join(".copylane").exists());
    }

    #[test]
    fn rejects_source_that_changes_during_copy() {
        let workspace = tempdir().expect("temporary workspace");
        let source = workspace.path().join("changing.bin");
        fs::write(&source, vec![1_u8; 200_000]).expect("write source");
        let destination = workspace.path().join("destination");
        let mut job = TransferJob::prepare(
            std::slice::from_ref(&source),
            options(&destination, ConflictPolicy::Fail, false),
        )
        .expect("prepare job");

        let result = job.run(&CancellationSignal::new(), |event| {
            if matches!(event, TransferEvent::BytesCopied { .. }) {
                let _ = fs::write(&source, vec![2_u8; 220_000]);
            }
        });
        assert!(matches!(result, Err(CopyError::SourceChanged(_))));
        assert!(!destination.join("changing.bin").exists());
    }

    #[test]
    fn rejects_resume_manifest_that_redirects_target_outside_destination() {
        let workspace = tempdir().expect("temporary workspace");
        let source = workspace.path().join("file.txt");
        fs::write(&source, "content").expect("write source");
        let destination = workspace.path().join("destination");
        let transfer_options = options(&destination, ConflictPolicy::Fail, false);
        let sources = vec![source];

        let mut job =
            TransferJob::prepare(&sources, transfer_options.clone()).expect("prepare job");
        let escaped_target = workspace.path().join("escaped.txt");
        job.manifest.plan.entries[0].target = escaped_target;
        job.persist_manifest().expect("write tampered manifest");
        drop(job);

        let result = TransferJob::prepare(&sources, transfer_options);
        assert!(matches!(result, Err(CopyError::Manifest { .. })));
    }

    #[test]
    fn rejects_symlinked_internal_state_directory() {
        let workspace = tempdir().expect("temporary workspace");
        let source = workspace.path().join("file.txt");
        fs::write(&source, "content").expect("write source");
        let destination = workspace.path().join("destination");
        let outside = workspace.path().join("outside");
        fs::create_dir_all(&destination).expect("create destination");
        fs::create_dir_all(&outside).expect("create outside directory");

        #[cfg(windows)]
        let link_result =
            std::os::windows::fs::symlink_dir(&outside, destination.join(".copylane"));
        #[cfg(not(windows))]
        let link_result = std::os::unix::fs::symlink(&outside, destination.join(".copylane"));
        if link_result.as_ref().is_err_and(|error| {
            error.kind() == std::io::ErrorKind::PermissionDenied
                || error.raw_os_error() == Some(1314)
        }) {
            return;
        }
        link_result.expect("create symlink fixture");

        let result = TransferJob::prepare(
            std::slice::from_ref(&source),
            options(&destination, ConflictPolicy::Fail, false),
        );
        assert!(matches!(result, Err(CopyError::UnsupportedEntry(_))));
    }
}
