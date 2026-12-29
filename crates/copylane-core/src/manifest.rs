use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::{CopyError, Result};
use crate::model::{ConflictPolicy, TransferPlan};

pub(crate) const MANIFEST_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct JobManifest {
    pub schema_version: u32,
    pub plan: TransferPlan,
    pub buffer_size: usize,
    pub states: Vec<EntryState>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum EntryState {
    Pending,
    Committing {
        had_existing_target: bool,
        verified: bool,
    },
    Completed {
        verified: bool,
    },
    Skipped,
}

impl EntryState {
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Completed { .. } | Self::Skipped)
    }
}

pub(crate) fn manifest_path(job_directory: &Path) -> PathBuf {
    job_directory.join("manifest.json")
}

pub(crate) fn write_manifest(path: &Path, manifest: &JobManifest) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(manifest).map_err(|error| CopyError::Manifest {
        path: path.to_path_buf(),
        message: format!("cannot serialize manifest: {error}"),
    })?;
    let temporary = path.with_extension("json.tmp");
    let backup = path.with_extension("json.bak");

    if !path.exists() && backup.exists() {
        fs::rename(&backup, path)
            .map_err(|source| CopyError::io("recover manifest backup", path, source))?;
    }

    let mut file = fs::File::create(&temporary)
        .map_err(|source| CopyError::io("create manifest temporary file", &temporary, source))?;
    file.write_all(&bytes)
        .map_err(|source| CopyError::io("write manifest temporary file", &temporary, source))?;
    file.sync_all()
        .map_err(|source| CopyError::io("flush manifest temporary file", &temporary, source))?;
    drop(file);

    if backup.exists() {
        fs::remove_file(&backup)
            .map_err(|source| CopyError::io("remove stale manifest backup", &backup, source))?;
    }
    if path.exists() {
        fs::rename(path, &backup)
            .map_err(|source| CopyError::io("backup manifest", path, source))?;
    }
    if let Err(source) = fs::rename(&temporary, path) {
        if backup.exists() {
            let _ = fs::rename(&backup, path);
        }
        return Err(CopyError::io("commit manifest", path, source));
    }
    if backup.exists() {
        fs::remove_file(&backup)
            .map_err(|source| CopyError::io("remove manifest backup", &backup, source))?;
    }
    Ok(())
}

pub(crate) fn read_manifest(path: &Path) -> Result<JobManifest> {
    match read_manifest_file(path) {
        Ok(manifest) => Ok(manifest),
        Err(primary_error) => {
            let backup = path.with_extension("json.bak");
            if backup.exists() {
                read_manifest_file(&backup).map_err(|backup_error| CopyError::Manifest {
                    path: path.to_path_buf(),
                    message: format!(
                        "primary manifest failed ({primary_error}) and backup failed ({backup_error})"
                    ),
                })
            } else {
                Err(primary_error)
            }
        }
    }
}

fn read_manifest_file(path: &Path) -> Result<JobManifest> {
    let bytes =
        fs::read(path).map_err(|source| CopyError::io("read transfer manifest", path, source))?;
    let manifest: JobManifest =
        serde_json::from_slice(&bytes).map_err(|error| CopyError::Manifest {
            path: path.to_path_buf(),
            message: error.to_string(),
        })?;
    if manifest.schema_version != MANIFEST_SCHEMA_VERSION
        || manifest.plan.schema_version != MANIFEST_SCHEMA_VERSION
    {
        return Err(CopyError::Manifest {
            path: path.to_path_buf(),
            message: format!(
                "unsupported schema version {}/{}",
                manifest.schema_version, manifest.plan.schema_version
            ),
        });
    }
    if manifest.plan.entries.len() != manifest.states.len() {
        return Err(CopyError::Manifest {
            path: path.to_path_buf(),
            message: format!(
                "entry count {} does not match state count {}",
                manifest.plan.entries.len(),
                manifest.states.len()
            ),
        });
    }
    Ok(manifest)
}

pub(crate) fn validate_resume(
    manifest: &JobManifest,
    job_id: &str,
    sources: &[PathBuf],
    destination: &Path,
    conflict_policy: ConflictPolicy,
    verify: bool,
) -> Result<()> {
    if manifest.plan.job_id != job_id
        || manifest.plan.sources != sources
        || manifest.plan.destination != destination
        || manifest.plan.conflict_policy != conflict_policy
        || manifest.plan.verify != verify
    {
        return Err(CopyError::Manifest {
            path: destination.join(".copylane").join("jobs").join(job_id),
            message: "job identity or options do not match the existing manifest".to_owned(),
        });
    }
    for (position, entry) in manifest.plan.entries.iter().enumerate() {
        if entry.index != position {
            return Err(CopyError::Manifest {
                path: destination.join(".copylane").join("jobs").join(job_id),
                message: format!(
                    "entry index {position} does not match stored index {}",
                    entry.index
                ),
            });
        }
        if entry.target == destination || !entry.target.starts_with(destination) {
            return Err(CopyError::Manifest {
                path: destination.join(".copylane").join("jobs").join(job_id),
                message: format!(
                    "target {} escapes destination {}",
                    entry.target.display(),
                    destination.display()
                ),
            });
        }
        let is_known_source = sources
            .iter()
            .any(|source| entry.source == *source || entry.source.starts_with(source));
        if !is_known_source {
            return Err(CopyError::Manifest {
                path: destination.join(".copylane").join("jobs").join(job_id),
                message: format!(
                    "source {} does not belong to the requested job",
                    entry.source.display()
                ),
            });
        }
    }
    Ok(())
}
