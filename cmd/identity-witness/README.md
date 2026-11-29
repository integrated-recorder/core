# Independent identity witness

`identity-witness` is a standalone HTTPS service for public signed Global
Identity and OwnerSubject histories. It is not part of Recorder startup and
must be operated independently. The service does not generate a signing key
when starting.

Generate a signing key once, offline, in a private directory:

```sh
mkdir -m 700 /var/lib/identity-witness
mkdir -m 700 /var/lib/identity-witness/data
identity-witness --generate-key \
  --signing-key /var/lib/identity-witness/witness-signing-key.pem
```

The command refuses to overwrite an existing key. It writes a 0600 PKCS#8
Ed25519 PEM file and prints only its public key and key ID. Distribute those
public values through the independently managed client trust configuration.
Back up the private key securely; losing it changes the witness identity.

For an installation whose legacy Global Identity history predates witness
enrollment, an operator may approve one exact recovery-root-signed transition
locally. Prepare the public history bundle and signed transition artifact on
the offline recovery workflow first, then run this command on the witness
host:

```sh
identity-witness approve-transition \
  --data-dir /var/lib/identity-witness/data \
  --signing-key /var/lib/identity-witness/witness-signing-key.pem \
  --transition-file /secure/transfer/integrated-recorder-identity-witness-transition.json
```

The command requires both terminal input and output and an exact typed
confirmation of the local witness key ID, controller Global Identity, subject
kind/ID, sequence, head, history digest, and issue time. It records approval in the
witness's private durable state and serves no HTTP approval endpoint. Only the
local witness signing key is read on this host; never copy an offline recovery
private key to a witness server. The approval establishes freshness only from
the chosen anchor and cannot prove that no later unwitnessed history existed.

Run the service with an existing private data directory and HTTPS certificate
and key:

```sh
identity-witness \
  --listen 0.0.0.0:9443 \
  --data-dir /var/lib/identity-witness/data \
  --signing-key /var/lib/identity-witness/witness-signing-key.pem \
  --tls-cert /etc/identity-witness/tls/fullchain.pem \
  --tls-key /etc/identity-witness/tls/private-key.pem
```

Equivalent environment variables are `IR_WITNESS_LISTEN`,
`IR_WITNESS_DATA_DIR`, `IR_WITNESS_SIGNING_KEY`, `IR_WITNESS_TLS_CERT`, and
`IR_WITNESS_TLS_KEY`. The listener is HTTPS-only; the default is
`127.0.0.1:9443`. Configure network exposure and TLS certificate renewal in the
host deployment. The TLS private-key file must be a regular, non-symlink 0600
file. `/healthz` returns only a fixed readiness response.
