# Building signed application releases

Official application releases are built for `linux/amd64` and `linux/arm64` by
`.github/workflows/release.yml`. New tags must match `vMAJOR.MINOR.PATCH`.
Each component is zero or a decimal integer without leading zeros. Suffixes
and build metadata are rejected before signing. Releases use the stable
channel. Existing tags, prerelease assets and compatibility paths are preserved.
Before publishing, the workflow verifies the downloaded file set, both signed
manifests, role digests, target commit and `SHA256SUMS` against the pinned
release root in `scripts/verify_stable_assets.py`.
The workflow runs the web checks
and Go test suite before building the Runtime Host, Control Plane, Recorder
Engine, and bundled generic HLS source adapter. The Docker image separately
bundles the `storage.local` Storage Provider Protocol v1 executable. Owncast
is first-party software but is not bundled. It is distributed from the official
Registry as v0.2.0 after its pull request passed required CI and artifact
validation and was merged. Current solo-maintainer policy does not require an
independent approving review.

Each target has its own signed manifest and artifact set:

```text
release-linux-amd64.json
release-linux-amd64.json.sig
runtime-host-linux-amd64
control-plane-linux-amd64
recorder-engine-linux-amd64
adapter-runtime-linux-amd64
```

The same names use `arm64` for the other target. The signed release protocol
retains the `adapter-runtime` role for compatibility; that artifact now
contains the `integrated-recorder-adapter-hls` generic HLS source executable.
It is not a platform-specific Owncast adapter. `storage.local` is built into
the production Docker image as a separate executable; it is not currently part
of the signed application update bundle. The Host imports bundled plugins
through their respective protocol-specific immutable catalog paths. Generic
adapter host code is part of the Control Plane and Recorder Engine binaries.
`cmd/release-pack` uses fixed protocol/schema compatibility declarations and
hashes the exact
packaged regular files. Compatibility is not inferred from semantic version
ordering. The published release also includes `SHA256SUMS` for all platform
manifests, signatures, and executable artifacts.

The release workflow requires the repository secret
`IR_RELEASE_SIGNING_PRIVATE_KEY_BASE64`, containing a base64-encoded Ed25519
private key, and the non-secret repository variable
`IR_RELEASE_SIGNING_KEY_ID`. It fails closed if either value is missing or the
private key is malformed. Production private signing material must remain in
the secret store; no development or test key is used to publish releases.

The Runtime Host must separately be configured with the matching trusted
Ed25519 public key under the same key ID before it can install a remote
release. Set `IR_RELEASE_TRUSTED_KEYS_JSON` in the Runtime Host environment.
The repository's Compose deployment passes this variable through from the
operator environment or Compose `.env` file. It contains public keys only; the
private signing key stays in the GitHub Actions secret store. The release
manifest and signature establish authenticity only when verified against that
externally provisioned trust root. In a deployed Host,
`GET /api/runtime/update` reports status and authenticated, CSRF-protected
`POST` requests to `/check`, `/stage`, `/activate`, and `/rollback` operate the
application release lifecycle. Development builds and deployments without a
trust root fail closed. This updates the application Control/Engine generation;
it does not replace the Runtime Host or container image.

Build identities are injected into Runtime Host, Control Plane, and Recorder
Engine through `internal/buildinfo` linker variables. Local development builds
retain their explicit `dev` identity and cannot install remote updates. The
release's `adapter-runtime` compatibility artifact is the bundled HLS
executable, and `storage.local` is the bundled local storage executable in the
Runtime Host image. Owncast is first-party software distributed through the
Registry, not a bundled plugin. Generic adapter discovery is Host-owned:
the exact Host-declared HLS executable is imported from `/adapters`;
`/external-adapters` is considered only when operator plugins are explicitly
enabled. The Host validates and snapshots each admitted executable into
immutable content-addressed artifacts and adapter sets. It does not scan
`/adapters` for arbitrary files. Bundled `storage.local` is imported into the same immutable
storage-provider artifact/set lifecycle as Registry providers, but it does not
require the Registry and cannot be uninstalled. The application generation is
the tuple `(application release, adapter set, storage provider set)`, so
changing either plugin set activates a new generation without restarting the
Host or container. The signed `adapter-runtime` role is built from
`cmd/bundled-plugins`. It serves HLS on stdio and storage.local in a
separate provider process. The v1 four-role release format stays unchanged.
A new Host can promote both bundled plugins from the verified release.
Legacy HLS-only packages keep the current storage pin. Existing
`/data/recordings` archives are adopted in place as the local provider root;
the Host-owned `/data/runtime` tree is not exposed to the provider. Application
release activation carries or deliberately updates the provider-set identity;
rollback must retain the exact older set while it remains a target.
This local restartless lifecycle is implemented. Plugin Registry v1/v2/v3
clients support operator-configured curated HTTPS catalogs and manual artifact
install/update through the same immutable import path; v3 adds publisher
affiliation while preserving v1/v2 parsing. The registry pins
artifact size and SHA-256; publisher PKI/signatures, a community registry
service, and plugin dependency resolution remain follow-on work. Registry
installed source and storage plugins automatically reconcile to the configured
`stable` selection for forward updates. The Host moves compatible recordings at
[a verified media boundary](ACTIVE_RECORDING_ENGINE_HANDOVER.md). Replacing
the Runtime Host itself still requires image maintenance. See
[`PLUGIN_REGISTRY_V1.md`](PLUGIN_REGISTRY_V1.md) and
[`PLUGIN_TRUST_MODEL.md`](PLUGIN_TRUST_MODEL.md) for the Registry schemas,
trust provenance, and runtime contract.

## Transition from a v0.2 development Host to 0.2.0

The official workflow exports only the validated Ed25519 public key in
`release-trust.json`. Verify it against a separately trusted fingerprint or
an independently retained, known-good signed release before enrollment.
The checksum list provides corruption detection and cannot establish trust
by itself. Never replace a key with a different value under the same ID.

An installed development Host cannot change its trust roots or source through
the web UI. Its development inbox requires a development version and its
prerelease GitHub channel excludes stable releases. For a one-time transition,
verify the official assets for the installed Linux architecture, copy the four
executables under their manifest names, and copy the manifest and signature
unchanged as `release.json` and `release.json.sig` into a dedicated directory.
Mount that directory read-only, readable by UID 10001. Set
`IR_RELEASE_BUNDLE_DIR` to the absolute container directory,
`IR_DEVELOPMENT_UPDATES=0`, and configure `IR_RELEASE_TRUSTED_KEYS_JSON`.
Retain any keys needed for already installed applications. Only trust keys
authorized to sign applications on this Host. Restrict write access to the
bundle to the deployment administrator.

Recreate only the Recorder service with the same image, mounts, ports and
project. Check the current application is healthy before using the UI.
Verify the offered version, commit and verified status before activation.
After activation keep the public trust configuration across recreations.
Removing the local source override on a subsequent restart selects GitHub
stable for the active stable application. Do not run an older installer that
would discard this configuration. If activation fails, inspect the active
generation before retrying. Do not delete state or force a downgrade.

## Signed patch upgrade and archive adoption gates for v0.2.4

The development workflow rehearses the signed browser update from v0.2.2
to the published v0.2.3 bundle. Before publication the release job repeats
the gate with the v0.2.3 Host and the freshly signed v0.2.4 application.
Both checks require exact tag commits, the pinned public signing key and
an isolated Docker NFSv3 volume. Chrome checks, stages and activates the
application. After restart the Host remains at its original identity and
both Control Plane and Engine must match the signed target. The v0.2.4
gate also reads the restored archives, watch list and retention candidates
after activation and after restart, with automatic cleanup disabled.

The separate `nfs-adoption.yml` job requires a new Host. It provisions a
disposable loopback kernel NFSv3 export, writes an archive through the
official v0.2.2 image on development branches and v0.2.3 on the release
tag. Both paths use a Docker named volume, then switch to the candidate
image and the Registry's official NFS provider. Chrome configures and
adopts the existing root. The job requires a wrong-root rejection, stale
request rejection, an idempotent retry, a new write, restart, reverse
adoption, file inventory and SHA-256 comparisons, and authenticated VOD.
The existing H.264 fixture is served on an isolated Docker network and
recorded through HLS before and after the switch. A Viewer checks the
exact init and media bytes as well as Chrome playback and seeking.
Publication requires both jobs. Never point the fixture at a live export.

After the release is public, run `gh workflow run nfs-adoption.yml --ref v0.2.4`
on the official repository. This tag dispatch requires the real installer
to resolve both published versions, preserve the existing named volumes,
and pass VOD and hash checks. Adoption then reuses that installed image by
immutable Docker ID on the runner's loopback network. A dispatch on a
branch only tests a source build.

For a later release update the explicit version pair, the runner ref
allowlist and the exact signed predecessor pins in `supportsImagePatch`
together. On the development branch, keep the `Test-Stable-Web: 0.2.0`
commit trailer for the release candidate to exercise the transition
from an installed, signed application to the new image and its restart.
An unrecognized ref stops publication. The historical
`prepare-stable-web.py` bridge remains specific to v0.2.0.

## Signed patch upgrade and archive adoption gates for v0.2.5

The development branch rehearses the signed browser update from published
v0.2.3 to published v0.2.4. The release tag repeats the check with the
v0.2.4 Host and the freshly signed v0.2.5 application. Both checks require
the exact predecessor tag commits, the pinned public signing key, and an
isolated Docker NFSv3 volume. The Host remains at its original identity
while the Control Plane and Engine match the signed target after activation
and restart. The restored archive, watch list and retention endpoints are
checked after both steps.

The NFS adoption job writes an archive using the official v0.2.4 installer,
then checks the candidate image, adoption, restart, reverse adoption,
file hashes and HLS playback. After publication, run
`gh workflow run nfs-adoption.yml --ref v0.2.5` on the official repository
to exercise the published v0.2.5 installer against v0.2.4 as well.

For the optional development-branch signed web transition and image fixture,
include the `Test-Stable-Web: 0.2.0` trailer in the candidate commit.
The release workflow always runs the signed upgrade and NFS adoption gates
before publication, independently of this trailer.

## Signed patch upgrade and archive adoption gates for v0.2.6

The signed release gate boots the exact v0.2.5 Host, activates the signed
v0.2.6 Control Plane and Engine in Chrome and checks their identities again
after restart. Web updates retain the existing bundled adapter pin. The
development rehearsal uses published v0.2.4 and v0.2.5 assets.

Run `gh workflow run nfs-adoption.yml --ref main` on the verified merge
before tagging. The adoption job starts with the official v0.2.5 installer
and an isolated Docker NFSv3 volume. It requires the new image to reconcile
the bundled v0.2.6 source and checks original byte downloads, HLS playback,
restart and reverse adoption. After publication, run
`gh workflow run nfs-adoption.yml --ref v0.2.6` to require the published
installer and release identity. Review both runs before reporting success.

## NFS and signed upgrades for v0.2.8

Require the CI, NFS adoption and NFSv4 Kerberos workflows on the candidate.
Dispatch `gh workflow run nfs-adoption.yml --ref main` on the verified
merge before tagging. Verify that every result belongs to that merge SHA.
The Linux Kerberos job installs the published 0.2.1 provider and checks
Host HTTPS, registration, capacity, recording, handoff in both directions
and restart against kernel NFS and an isolated MIT KDC. During HLS recording
on a krb5p-only export, a controlled catalog offers the released 0.2.1
executable to a Host using the released 0.2.0 provider. Require exactly one
writer epoch change, no gaps and byte-exact playback. A separate lease
fixture checks pending secret edits. No test credentials are published.

The tag workflow repeats adoption and Kerberos checks and activates the
newly signed application over the v0.2.7 Host in Chrome with a Docker NFSv3
volume. It must finish before publishing. Re-download the release assets,
verify both architectures against the pinned signing key and dispatch
`gh workflow run nfs-adoption.yml --ref v0.2.8` after publication. Only
this last run exercises the published v0.2.8 installer and tag identity.
