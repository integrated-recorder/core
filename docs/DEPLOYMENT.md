# Deployment and operations

This guide documents the supported Docker installation. For a fresh install, the only application-specific input is the absolute host directory that will hold recording archives.

## Supported hosts and prerequisites

The image runs a Linux application build for `amd64` or `arm64`. Supported local Docker targets include Linux, Docker Desktop's local Linux engine on macOS, and Docker Engine integrated with WSL2. The installer requires Docker Engine, Docker Compose v2.20 or newer, Git, and Python 3.9 or newer. It rejects remote Docker contexts because a bind mount must refer to the same host directory supplied by the operator.

The Docker daemon must be able to read the checked-out source and access the recording path. On Docker Desktop, share the source and recording directories with Docker Desktop. The installer builds the official source locally; Integrated Recorder does not currently publish a Docker image.

## Fresh installation

From the official repository checkout:

```sh
git clone https://github.com/integrated-recorder/core.git
cd core
./scripts/install.sh --recordings-dir /absolute/path/to/recordings
```

The installer reads published release metadata from `integrated-recorder/core`. It prefers the latest published stable release, and selects the newest published prerelease only when no stable release exists. Drafts are excluded. It resolves the selected tag to a commit SHA, checks the release manifest identity and required role artifacts, fetches that exact tag, checks that Git resolves it to the same SHA, and builds only that detached source tree. Use `--version v0.1.0-rc.8` to pin a release. When a prerelease is selected, the installer says so before building.

The Docker build receives `VERSION`, `COMMIT`, `BUILD_TIME`, and `RELEASE_CHANNEL`. `BUILD_TIME` is the selected commit's Git committer timestamp in the same `%cI` representation used by the official release workflow. The installer checks the image labels and the actual Runtime Host and Control Plane build-info strings; the Recorder Engine, HLS adapter, and storage provider are also checked for presence in the image. After startup it checks the Host's reported version/channel, authentication state, health endpoint, and setup page. It does not claim the locally built executables are byte-for-byte identical to the signed Linux release binaries. The official source release has signed executable manifests, but this Docker source build does not independently verify those signatures.

## Deployment layout and persistent data

The installer writes private deployment metadata and a generated `compose.yaml` in the platform's per-user application-data directory:

| Host | Default install directory |
| --- | --- |
| Linux / WSL2 | `${XDG_DATA_HOME:-$HOME/.local/share}/integrated-recorder` |
| macOS | `$HOME/Library/Application Support/Integrated Recorder` |

It records the selected tag, commit, build time, channel, architecture, host port, source checkout, and canonical archive path in `deployment.json`. A pending deployment record allows an interrupted installation to resume safely. The exact release source is cached under `source/<commit>/` and is checked for modifications before a build.

Compose uses the isolated project `integrated-recorder` and a dedicated named volume `integrated-recorder_application-state` mounted at `/data`. `/data` holds durable application configuration, authentication and sessions, Runtime Host owner/generation state, plugin catalogs and artifacts, storage-provider metadata, recovery coordination, and other management state. It is not a disposable cache.

Compose bind-mounts the chosen host directory at `/data/recordings`. When TURN is configured, it also mounts the shared secret read-only at `/run/secrets/ir-peer-turn-secret`. The nested bind mount overlays that directory inside the parent `/data` named volume, so recording media is not silently stored in Docker's application-state volume. Compose uses a long bind-mount declaration with host-path auto-creation disabled; the installer also probes the exact resolved path before starting the service. It never moves or copies existing archive contents.

## Directory ownership and NFS/POSIX storage

The production container runs as UID:GID `10001:10001`. The application sets the dedicated archive root to mode `0700`, then creates private archive objects below it. The installer creates the requested directory if needed and runs a disposable test as UID:GID 10001 that checks `chmod`, write, read, same-directory rename, and delete. The probe file is removed before installation continues.

If a newly created or empty dedicated archive directory is not writable, the installer may change ownership of that exact directory to `10001:10001` using a short-lived container. It never recursively changes ownership and never changes the parent media directory or neighboring archives. It does not attempt that ownership adjustment on a nonempty directory. If validation fails, it stops before reporting success and gives a narrowly scoped correction. For NFS with root-squash, assign the numeric UID/GID or a suitable ACL on the NFS server; changing ownership from a client container may be prohibited. Do not weaken permissions on a shared parent directory.

The installer validates the directory at install time and assumes an existing NFS mount remains available. It does not add an NFS watcher or silently fall back to Docker-managed storage. If the Docker daemon cannot access the path, the permission probe fails and the app is not started.

## Network and browser setup

The Runtime Host listens inside the container on port `8080`. The installer uses host port `8080` when available; otherwise it binds an available port on `127.0.0.1` and prints the actual URL. `--port N` requests a specific loopback port and fails if it is already occupied. The installer does not expose the login/setup UI to the LAN or public internet.

Open the printed `/setup` URL and choose the first Owner login and password. There is no setup code or CLI claim step. The first account is created once through the browser and is signed in immediately. If LAN access is enabled before setup, the first person to reach the page can become Owner; restrict network access and create the account yourself first.

### Network binding and HTTPS

Default installation binds HTTP to `127.0.0.1`. To explicitly allow LAN access, add `--bind 0.0.0.0`, or provide a specific host interface IP. HTTP on a LAN is unencrypted; use a firewall and prefer HTTPS for credentials. A first-run LAN setup can be claimed by the first visitor.

The Runtime Host directly serves HTTPS with Go's TLS stack; there is no proxy/TLS container. Compose publishes the HTTP port (default `8080`) and TLS port (default `8443`) on the selected host address. Both bind to loopback by default. Choose ports with `--port` and `--https-port`, and choose LAN exposure explicitly with `--bind 0.0.0.0` or a specific interface IP. These mappings can be changed by rerunning the installer without changing the pinned app release. Confirm firewall policy before using LAN binding; the first browser to complete setup becomes Owner.

After first Owner setup, use **System → HTTPS access**. Enter the DNS name or IP clients actually use and first enable the generated self-signed listener. Reopen the UI at its HTTPS URL, accept/trust that certificate for the configured name, then upload a replacement PEM certificate chain and matching private key. The server validates key match, validity, and all configured names. Private-key uploads are accepted only over HTTPS, never over cleartext HTTP. Key material is saved in `/data/security/https.json` inside the private application data volume with 0600 file permissions and is never returned by the API. Session cookies set over HTTPS are Secure, HttpOnly, and retain the existing SameSite/CSRF rules.

The HTTPS screen can request a public ACME certificate for one DNS name. DNS must resolve to this host's public address, inbound TCP 443 must reach the configured HTTPS mapping, and the installer must publish host port 443 with `--https-port 443`. Runtime Host uses ACME TLS-ALPN directly and stores the resulting private key in its protected ACME cache. Issuance starts on the first HTTPS connection; status remains pending until the certificate is actually obtained, and HTTP redirect stays off until the certificate is ready. Keep public access restricted until the first HTTPS request succeeds; while issuance is pending, the application remains available over its explicitly configured HTTP binding for recovery. An issuance failure is reported without exposing provider errors; verify DNS and port forwarding, then retry by visiting the domain. Certificates renew automatically. For private CA, upload a matching PEM pair over HTTPS; clients must trust that CA. Self-signed certificates have a two-year lifetime and are regenerated automatically at Runtime Host startup within 30 days of expiration; operators can rotate them sooner from the UI. Replacing a user-provided certificate uploads a new validated pair. Port conflicts prevent TLS listener activation and are shown as a safe status/error; no unrelated service is stopped.

Existing installs retain their release pin, data volume, archive path and bind settings on an ordinary rerun. `--bind`, `--port`, and `--https-port` update network publication only. HTTPS certificate configuration remains in persistent `/data` and is enabled or disabled through the authenticated UI. Disabling HTTPS removes only its listener and does not remove certificate/application/archive data. HTTP/HTTPS changes do not imply an application release upgrade.

The HTTPS status separates the saved HTTP redirect preference from whether redirects are currently active. Disabling HTTPS stops the TLS listener and HTTP redirects while preserving the certificate mode, hosts, certificate/private key, and redirect preference. The settings page moves the current browser from the HTTPS URL to the published HTTP port and preserves the authenticated session and CSRF token. **Re-enable saved HTTPS settings** starts the existing configuration again; it reuses a valid certificate, renews a near-expiry self-signed certificate under the existing policy, and refuses an expired custom certificate. A disabled configuration remains disabled after Runtime Host restart.

When HTTPS redirection is active, the v0.2 installer checks setup status and HTML on the configured bind address and published TLS port. The local Runtime Host confirms the configured name and supplies the public leaf for self-signed or uploaded certificates through Docker Compose. Private keys stay inside the container. ACME and older images require system certificate trust. A certificate mismatch or failed verification leaves the normal generation-aware retry policy in effect.

## Normal operation

The installer prints the exact project/file command prefix for the generated Compose file. Use that prefix for each operation:

```sh
docker compose --project-name integrated-recorder --file /path/to/install/compose.yaml logs -f archiver
docker compose --project-name integrated-recorder --file /path/to/install/compose.yaml stop
docker compose --project-name integrated-recorder --file /path/to/install/compose.yaml start
docker compose --project-name integrated-recorder --file /path/to/install/compose.yaml restart
```

Use `docker compose ... ps` to inspect service state. The container health check polls `/healthz`; the installer also checks `/api/setup/status` and the browser setup route before it marks installation successful. `deployment.json` and Docker image labels contain the selected release identity. The Runtime Host setup status/API reports the active Host build identity. The installer never stores Owner credentials.

To verify the running version, use the host port printed by the installer:

```sh
curl -fsS http://127.0.0.1:<selected-port>/api/setup/status
```

The response includes the Runtime Host version and release channel. The selected source commit and build timestamp are also recorded in the private `deployment.json` file in the install directory.

Do not use `docker compose down -v`, `docker volume prune`, or global Docker cleanup as routine operations. Those actions can delete durable application state or unrelated services.

## Release pinning and upgrades

Re-running the installer without `--upgrade` keeps the version in `deployment.json`; it does not ask GitHub for a newer application version or replace the pinned release. An interrupted fresh installation resumes its pending release. If an explicitly requested upgrade was interrupted, repeat it with `--upgrade` (and the same `--version` if one was specified) to resume; a routine rerun refuses to finish a different pending version. The configured recording directory is also pinned and cannot be changed by a routine rerun. Retrying `--upgrade` without a version keeps the pending tag and commit even if another release appears. Once Compose has been started, retries require the existing state volume even after an intervening image verification failure.

To explicitly select a newer official release, run the maintained installer from an up-to-date official repository checkout:

```sh
./scripts/install.sh --upgrade --recordings-dir /same/absolute/recordings/path
```

Add `--version vX.Y.Z` to pin the upgrade target. The installer builds the exact selected tag and reuses the existing `/data` volume and archive bind. Runtime Host keeps the prior generation immutable and stages a separate generation with the candidate image's exact version and commit. It preserves the prior adapter and storage provider pins. An existing signed installed release takes precedence and must pass its signature, digest, and compatibility checks; a present but damaged release is a hard failure and is never reinterpreted as an image-bundled release. For older image-bundled generations without a signed release directory, the installer passes the prior exact pinned image identity only during an explicit upgrade so Host can distinguish that migration case.

Upgrade failure handling follows the durable generation registry. If the prior generation is still active and candidate activation has not committed, the installer can restore the previous Compose definition; it keeps the pending candidate metadata and source so the same `--upgrade` command (and `--version`, if pinned) can be retried. If the candidate generation is already active, or the registry cannot be read confidently, the installer keeps the candidate Compose and pending metadata instead of starting an older Host against newer durable state. Retry the same upgrade to continue forward. Do not manually replace the image or edit generation metadata to force a rollback. A Docker image rollback is not an application-generation rollback, and application data schema rollback is not guaranteed.

Host/container replacement is a maintenance event and is not the Runtime Host's restartless application-generation handover; plan upgrades when no live recording is in progress. Back up both the complete `/data` volume and the recordings bind before upgrading. Keep prior signed `runtime/releases` directories when a generation references them; they are required to verify and recover that signed generation. Do not delete the state volume, archive, or release directories as part of retry or rollback. Follow release notes and confirm the prior and candidate image identities before retrying.

An older manually created Compose deployment or detected `recording-data`/application-state volume is not adopted automatically. The installer refuses to guess its layout, mount point, or ownership. Preserve it and plan a separately verified migration; do not point a fresh installation at an existing archive tree without confirming the storage layout.

## Backups and recovery

Stop the service or take consistent snapshots of all storage at the same point in time. Restrict backup access. Credentials and secret configuration in `/data` are not encrypted at rest by default, and published restored copies contain plaintext.

On Linux NFS, new restored copies require hard links and working file locks. Preserve hard links across the entire hidden `.ir-restored-copies` tree in a single backup and restore operation. A recording entry and its hidden `.linked-restore-v1-*` directory must stay together. Copying each file independently breaks the publication link and playback is refused.

1. Save the entire named `/data` volume and the separate host directory mounted at `/data/recordings`, including hidden files. Preserve numeric ownership and private permissions. On v0.2, the volume holds identity and authority history, leases, `/data/security/node-key-v1.json` (10001:10001, 0600 when present) and `/data/replication/ciphertext` including signed key envelopes. The recording directory holds `.ir-restored-copies`. Protect the owner's browser recovery material separately. A key envelope alone cannot unlock the archive.
2. Save the installation directory, including `deployment.json`, `compose.yaml`, `source/<commit>/` and any pending deployment files. Metadata and Compose retain Discovery endpoints, Witness pins and threshold. Back up the external TURN secret securely or arrange a replacement with the relay operator.
3. Keep the original Node offline before starting the restored one. Restore both data roots and the installation directory, check host paths, TURN file permissions and pinned trust settings, then start the matching release. Confirm the Node ID matches, play an existing recording and check any restored copies. Remote operations requiring fresh authority also need a reachable quorum.

Witness operators must [back up and verify Witness state separately](v0.2.0/PROTOCOL_WITNESS_V1.ko.md). Keep the `identity-witness backup-inventory` digest independently of the backup. Keep the restored Witness isolated from incoming requests until `identity-witness verify-restore --expected-inventory "$BACKUP_INVENTORY"` succeeds and the operator confirms the key and endpoint. The remaining Witnesses must meet the original threshold without it. A 2-of-2 configuration cannot pass this check.

Do not routinely delete or recreate the application-state volume to troubleshoot. For startup problems, inspect the deployment's logs and `docker compose ... ps`; for archive permission errors, rerun the installer after correcting ownership on only the dedicated archive directory. For missing/corrupt installation metadata, stop and inspect the existing volumes before recovery rather than starting a fresh project over them. Password recovery is local-only and is described by the Runtime Host's `reset-password` command.

## Release trust and Plugin Registry

The installer builds the image from the selected official tag. For an official numeric stable release it configures the pinned Ed25519 public key in `IR_RELEASE_TRUSTED_KEYS_JSON`. No private signing material is needed. A full or conflicting operator trust set disables default automatic activation. Never obtain a new trust root from an unverified update.

The first deployment of an automatic-update capable Runtime Host is a one-time **image upgrade**. Use the normal installer above when no recording is active. Updating the application in an older Host cannot replace PID 1. On a pending image transition, background changes wait for the installer's matching local commit receipt. If the installer reports a missing receipt after commit, follow its recovery instructions and keep the verified image and data.

After setup, the Host checks for a newer signed stable application about every 15 minutes. It rechecks the signature, sizes, hashes and compatibility before switching generations. A manually staged generation takes priority. Set `IR_APPLICATION_AUTO_UPDATE=0` when invoking the installer to persist an opt-out, or `1` to resume. Custom Compose deployments can set `IR_APPLICATION_AUTO_UPDATE_INTERVAL_SECONDS` (60–86400 for the network feed). A local signed inbox needs explicit opt-in. Development feeds do not update automatically. The image pin in `deployment.json` and the running application version can differ. Inspect **System → Updates** (`/system/updates`) for the last check and successful activation. A rollback holds the reverted release until a newer candidate is available or an operator explicitly acts.

Once a new generation becomes the default, the Host checks each recording for a [verified media boundary](ACTIVE_RECORDING_ENGINE_HANDOVER.md). Unsupported changes keep the prior owner. Application update preferences do not change the separate Registry schedule.

| Component | Behavior during recording |
| --- | --- |
| HLS | Finish acquired segments. A changed source binary also requires source continuity, matching bytes at the overlap and the adjacent next segment. |
| Continuous input, including SOOP Grid | Transfer the reader after every track reaches a committed unit. The original producer keeps the upstream connection until it ends. New connections use the new plugin. |
| Bundled local storage and official NFS | Require unchanged trust, protocol, instance, configuration and a verified archive root. A location edit requires explicit action. |
| Web | Open tabs retain the running UI and unsaved edits and reconnect the progress feed. New page loads use the new UI. |
| Runtime Host and container | Replace through the installer during a quiet window. |

The official Plugin Registry catalog is configured separately and remains enabled for normal plugin discovery/update behavior. Plugin artifacts and desired state are stored under `/data`; plugin lifecycle updates are distinct from rebuilding or replacing the Docker image.

### Distributed identity on v0.2 development builds

Local recording needs no network configuration. On a compatible installation pass `--identity-network-config /absolute/public-network.json` to the installer, retaining the original `--install-dir` if non-default. This option does not upgrade the application.

```json
{
  "discovery": ["https://d1.example.org", "https://d2.example.org"],
  "threshold": 2,
  "witnesses": [
    {"url": "https://w1.example.org", "public_key": "<W1>"},
    {"url": "https://w2.example.org", "public_key": "<W2>"},
    {"url": "https://w3.example.org", "public_key": "<W3>"}
  ]
}
```

Replace all origins and placeholders. Supply distinct HTTPS hosts for 2–8 Discovery services and 2–16 witnesses. Set the threshold to more than half the pins (at least 3 for 4 witnesses). Smaller thresholds are rejected, including saved settings. Coordinate the same trust set and threshold across nodes before enabling remote operations. Verify each 32-byte Ed25519 public key out of band with its independent operator and use unpadded base64url. Different hostnames cannot establish operator independence. Two of three receipts do not prove global consensus. Keep credentials and private keys out of this file because the public configuration persists in Compose and installation metadata.

Omit the option to reuse pinned values. Complete any pending installation with unchanged pins first. Use `--disable-identity-network` to remove both service settings while retaining local data and key history. Remote operations requiring fresh authority fail closed without the configuration or a quorum.

### Optional peer relay (v0.2 development builds)

Use `--peer-stun-urls 'stun:stun.example.org:3478'` for UDP STUN. Each STUN or TURN list accepts up to eight comma-separated URIs with a DNS name, IPv4 or bracketed IPv6 address. Write `scheme:host[:port]` without `//`, paths, credentials or fragments. Only TURN accepts `?transport=tcp` or `?transport=udp`. The current ICE gatherer does not support `stuns:`. No secure endpoint is downgraded. If a saved URI is rejected, pass a corrected list explicitly on retry. The installer validates syntax, not network reachability.

For a coturn REST deployment under your control, add `--peer-turn-urls 'turns:relay.example.org:5349?transport=tcp' --peer-turn-secret-file /absolute/private/turn-secret` to the installer. Replace the example with your actual address. Use a dedicated regular file readable by container UID 10001, owner access only (0400 or 0600), no symlink, at most 1024 bytes including line endings and at least 32 bytes after trimming whitespace. Only enroll nodes trusted to hold the shared secret. Never put its contents in URLs, network JSON, logs or shell arguments.

To rotate after installation, explicitly select a new private file path, even if the old file is gone. Retries without a replacement still require the saved file. Use `--peer-ice-relay-only` for a relay test. Confirm an actual relayed peer connection and data transfer before counting the test. Return to direct negotiation with `--no-peer-ice-relay-only`. Use `--disable-peer-ice` to remove all configured ICE servers.
