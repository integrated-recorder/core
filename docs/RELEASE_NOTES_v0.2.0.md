## Integrated Recorder 0.2.0

- Follow live and DVR downloads in the recording view, including transferred bytes, worker movement, retries and missing segments. The view returns to the latest 96 segments after five seconds.
- Inspect recording filesystem capacity separately from the recorder's own data. Capacity reporting requires a compatible storage provider.
- Explore passkeys, node enrollment, encrypted snapshots and peer playback. Distributed features still require operator configuration. Independent physical nodes, external NAT/TURN, physical iPhone playback, production migration and independent security review have outstanding acceptance gates. Keep verified local backups.

### Updating

Back up application state and archives together. Keep the current image, trust configuration and installed releases. Finish recordings before reconfiguring the Host.

A development inbox only accepts development packages. Do not enter the release commit in that mode. On a compatible development Host, configure the verified official public trust key and a read-only local signed release directory, with development selection disabled. Then use **System → Updates → Check → Stage → Activate**. Confirm version 0.2.0 and the tag commit for the application, active Control and default Engine after restart. The web update does not replace the Docker image, Runtime Host or bundled storage provider.

The Linux packages include an Ed25519 signature per manifest. Authenticate the public key independently before enrollment. Do not use a key supplied solely by an untrusted download. See [release verification and transition instructions](https://github.com/integrated-recorder/core/blob/v0.2.0/docs/RELEASING.md).
