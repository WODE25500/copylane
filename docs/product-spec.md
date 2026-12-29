# CopyLane Product Specification

## Positioning

CopyLane is a reliable file-transfer engine for large files, external drives,
and video media workflows.

Core promise:

> Transfers can be interrupted, integrity can be proven, and replacing an
> existing file never silently destroys the original.

The first release does not attempt to reproduce every TeraCopy feature and
does not claim unmeasured speed advantages.

## First-milestone acceptance criteria

1. Copy individual files and directory trees recursively without following symbolic links.
2. Support `fail`, `skip`, `overwrite`, and `rename` conflict policies.
3. Write persistent temporary files inside the destination; incomplete content must never appear as the final file.
4. Resume from an existing partial file when the same command is rerun after interruption.
5. Support optional BLAKE3 verification before committing the final target.
6. Back up an existing target on the same volume and restore it if replacement fails.
7. Delete successful job metadata; preserve recoverable state after failure, cancellation, or a crash.
8. Handle empty directories, empty files, Unicode paths, and files larger than one buffer.
9. Reject destinations inside source directories to prevent recursive self-copy.
10. Pass tests, formatting, Clippy, and RustSec dependency auditing.

## Non-goals

- Desktop UI or Explorer integration.
- Parallel scheduling optimization.
- Pause buttons, speed graphs, or queue management.
- Network transfer or cloud synchronization.
- Duplicate-file detection.
- Low-level direct disk writes.

## Roadmap

### Milestone 2: Desktop experience

- Tauri desktop interface.
- Drag-and-drop sources and destinations with live speed, ETA, and cancellation status.
- Job queue, retry controls, and failed-file list.
- Explorer "Paste with CopyLane".

### Milestone 3: Reliability and performance

- Adaptive scheduling for small and large files.
- Multi-volume scheduling and sequential I/O policy for HDDs.
- Optional post-copy `sync_all` durability mode.
- Million-file benchmarks and memory bounds.

### Milestone 4: Provable delivery

- Exportable BLAKE3 manifests.
- Transfer reports with failure summaries.
- Backup verification and incremental backup.

