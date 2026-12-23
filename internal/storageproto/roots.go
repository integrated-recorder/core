package storageproto

import "context"

// The advisory filter is only for callers that discard all non-root keys.
// Existing v1 servers ignore the HTTP header and return the normal superset.
// No descriptor, cursor, or object access semantics change.
const rootsHeader = "X-IR-Recording-Roots"

type rootsHint struct{}

func WithRecordingRoots(ctx context.Context) context.Context {
	return context.WithValue(ctx, rootsHint{}, true)
}

func RecordingRootsOnly(ctx context.Context) bool {
	return ctx.Value(rootsHint{}) == true
}
