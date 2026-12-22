#!/bin/sh
# Bounded mutation runs, separate from the seed corpus run by go test.
set -eu
fuzz() {
  go test -run '^$' -parallel=2 -fuzz="^$2$" -fuzztime=3s "./internal/$1"
}
fuzz identityprotocol FuzzCanonicalizeIsIdempotent
fuzz identityprotocol FuzzVerifyEventFailsClosed
fuzz identitywitness FuzzWitnessFieldNames
fuzz signalingprotocol FuzzParseCanonicalMessageCanonicalRoundTrip
fuzz authority FuzzParseSignedGrant
fuzz authority FuzzParseAuthorityEvent
fuzz archivesnapshot FuzzParseSnapshotCanonicalRoundTrip
fuzz cryptoarchive FuzzParseKeyEnvelopeCanonicalRoundTrip
fuzz cryptoarchive FuzzParseSessionDEKEnvelopeCanonicalRoundTrip
