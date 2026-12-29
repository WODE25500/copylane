# Security Policy

## Supported versions

Security fixes are applied to the latest published `0.1.x` release.

## Reporting a vulnerability

Please use GitHub's private vulnerability reporting for this repository. Do not
open a public issue containing a working exploit, access token, personal file
path, or transfer manifest.

Include:

- the affected version and operating system;
- a minimal reproduction using synthetic files;
- the expected and actual behavior;
- the potential impact;
- any suggested mitigation.

## Security and data-safety model

- Source files are opened read-only and are never modified or deleted.
- CopyLane rejects symbolic links and other non-regular entries.
- Destination paths are planned from relative source paths and cannot contain
  parent-directory traversal components.
- An incomplete destination is never exposed as the final file.
- Overwrite replaces a target only after creating a same-volume backup.
- Source size and modification time are checked again after copying. A file
  that changes during the transfer is rejected.
- Transfer manifests contain local source and destination paths and must not be
  published as issue attachments.

