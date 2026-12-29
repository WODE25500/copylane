# Changelog

All notable changes to CopyLane are documented in this file.

## 0.1.1 - 2026-12-29

### Changed

- Make English the default language for CLI help, progress, reports, and
  primary project documentation.
- Provide dedicated Simplified Chinese README and product-spec translations.

### Fixed

- Harden cancellation handling during final write, durability, and
  verification phases.
- Reject resume manifests that redirect sources or targets outside the
  requested job.
- Reject symbolic links inside destination-controlled state paths.

## 0.1.0 - 2026-12-29

### Added

- Initial resumable, BLAKE3-verifiable copy engine and CLI.
- Conflict policies, backup-and-restore replacement, source-change detection,
  persistent transfer manifests, and progress events.
