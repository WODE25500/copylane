# CopyLane

English | [简体中文](README.zh-CN.md)

[![CI](https://github.com/WODE25500/copylane/actions/workflows/ci.yml/badge.svg)](https://github.com/WODE25500/copylane/actions/workflows/ci.yml)

**Verified file transfers that can survive interruptions.**

CopyLane is a local-first file transfer engine for large files, external drives,
and media libraries. The first milestone provides a Rust core library and CLI:

- recursive directory copy without following links;
- resumable partial files after Ctrl+C or process interruption;
- optional BLAKE3 source-to-destination verification;
- `fail`, `skip`, `overwrite`, and automatic `rename` conflict policies;
- backup-and-restore protection when replacing an existing target;
- modification-time preservation and persistent transfer manifests;
- progress events designed for a future desktop UI.

The project is an early `0.1.1` preview. A desktop UI, Explorer integration,
parallel directory scheduling, and transfer queues are deferred to later
milestones.

## Build

Rust 1.89 or newer is required.

```powershell
cargo build --release -p copylane-cli
```

Windows binaries are published in [GitHub Releases](https://github.com/WODE25500/copylane/releases).
The current binary is not code-signed, so Windows SmartScreen may show a prompt.

## Use

Copy one or more files or directories into a destination directory:

```powershell
copylane copy "E:\Media\Show" "F:\Backup" --to "D:\Archive"
```

Verify every completed file with BLAKE3:

```powershell
copylane copy "D:\Archive\Show" --to "E:\Backup" --verify
```

Resolve existing destination files explicitly:

```powershell
copylane copy "source.mov" --to "D:\Archive" --conflict rename
```

Supported conflict policies:

| Policy | Behavior |
| --- | --- |
| `fail` | Stop during planning and leave existing files untouched |
| `skip` | Keep the existing destination item |
| `overwrite` | Back up the existing target, replace it, then remove the backup |
| `rename` | Create `name (1).ext`, `name (2).ext`, and so on |

If the process is interrupted with Ctrl+C, run the same command again.
CopyLane stores a deterministic job manifest and resumes from the partial file.
Press Ctrl+C twice to terminate immediately without a graceful checkpoint.

## Safety model

- The source file is never modified or deleted.
- Partial files live under `.copylane/jobs/<job-id>` in the destination root.
- A destination file is replaced only after the complete partial file has been
  written and, when requested, verified.
- An overwritten target is moved to a same-volume backup before replacement and
  restored if the replacement rename fails.
- Symbolic links and other non-regular filesystem entries are rejected rather
  than silently skipped or followed.

## Current limitations

- Copies are sequential in this milestone. A future scheduler will decide when
  concurrency helps rather than assuming it always does.
- Directory modification times are not restored yet; file modification times
  are preserved.
- The current CLI has no cloud, network, telemetry, or agent integration.
- The database-free transfer manifest is local JSON. A corrupt or unrecognized
  manifest fails closed and leaves partial files available for inspection.

See [SECURITY.md](SECURITY.md) for vulnerability reporting and
[CHANGELOG.md](CHANGELOG.md) for release history.

