# Integrated Recorder 0.2.1

This maintenance update addresses repeated archive traversal during cold startup, particularly on Docker NFSv3 volumes. The bundled local provider can discover recording headers without descending into media trees. Ordinary pagination resumes in lexical order. Sealed recordings no longer hydrate a live playback window during recovery. Recovery fencing and checks for incomplete archives remain in place.

**Use the image installer for this fix.** Web activation replaces the application generation but leaves the running Host and pinned provider in place. Use the [upgrade and recovery guide](https://github.com/integrated-recorder/core/blob/v0.2.1/docs/UPGRADE_0.2.1.md). The installer can advance a bundled local provider on the same legacy storage instance with identical configuration. External and operator-selected providers keep their existing contracts.

The Engine readiness default is ten minutes. The Host reports pending work and backs off after repeated Engine startup failures. A slow or unavailable mount can still delay startup. Legacy sidecar reconciliation and unsealed archive recovery still require I/O. No on-disk archive format conversion is required.
