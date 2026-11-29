package main

import "github.com/integrated-recorder/core/internal/lease"

// Keep the short local name at the Control Plane wiring boundary while the
// verifier implementation is shared with product-level acceptance fixtures.
type localLeaseKeyResolver = lease.HistoryKeyResolver

var errLeaseIdentityKeyUnavailable = lease.ErrIdentityKeyUnavailable
