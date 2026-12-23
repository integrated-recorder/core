# Docker recovery and upgrade to 0.2.1

Use only after the official stable tag and assets are published. Verify the signed manifests against the existing trusted public key and check SHA256SUMS. The installer builds the image from pinned Git source. That build is distinct from the signed application executables.

1. Record the running container ID and image ID, deployment directory, ports, mount sources, NFS options, numeric owner, active generation, application and plugin pins. Keep the running image locally. Stop recordings normally, let writes drain and take a consistent backup of the installation directory, all of /data including runtime/releases, and the separate archive. Keep secrets private. Confirm the intended NFS export and UID/GID 10001 access before continuing.
2. Use a clean checkout of the published tag. Run as the installation owner, against the original installer directory. A fresh install uses `./scripts/install.sh --version v0.2.1 --recordings-dir /absolute/path`. Do not use a fresh install to repair an existing deployment.

```sh
./scripts/install.sh --install-dir "$IR_INSTALL_DIR" --upgrade --version v0.2.1
```

3. For a verified maintenance Host whose local tag moved, independently inspect the running image, build provenance, binary identities and mounts. If deployment identity is unchanged, append `--expected-running-image-id sha256:<full-running-image-digest>`. The value must be the full immutable image ID taken from the running container, not the container ID or the current tag's target. If the executable identity, configuration or mount differs, stop. Do not retag the image, erase metadata, or use the historical prepare-stable-web.py bridge to switch Hosts.
4. Verify /healthz, /api/setup/status and the authenticated update page. Confirm Host, Control Plane and Engine version and commit, the same archive mount and storage instance, the intended provider artifact, account access and VOD. Restart and check again. A web-only update leaves the prior Host deadline and storage executable in service.
5. On failure keep deployment.pending.json and both images. Retry the same command. An active or indeterminate candidate must be reconciled forward. Do not start the old image over newer durable state. If the old signed application cannot be verified, recover its original release directory and trust configuration from a consistent backup. Never delete a damaged release to force bundled selection.

For slow mounts configure the Runtime Host environment variable `IR_ENGINE_READY_TIMEOUT_SECONDS` (1–1800, default 600). Control readiness has a separate 45-second budget. Check Host logs for elapsed time and changes in completed provider operations. A static count may indicate a slow blocking operation. It is not proof of deadlock. Repeated Engine startup failures back off for 15–300 seconds. A Docker healthcheck alone does not prove archive recovery or protocol compatibility.
