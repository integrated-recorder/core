package discovery

import (
	"testing"
	"time"
)

func TestRequestLimiterUsesScopedIdentityHistoryReadBudget(t *testing.T) {
	limiter := &requestLimiter{buckets: map[string]rateBucket{}}
	readLimiter := &requestLimiter{buckets: map[string]rateBucket{}}
	now := time.Unix(1_800_000_000, 0)
	for i := 0; i < requestsPerMinute; i++ {
		if !limiter.allow("192.0.2.10:12345", now) {
			t.Fatalf("request %d of ordinary per-minute budget was rejected", i+1)
		}
	}
	if limiter.allow("192.0.2.10:12345", now) {
		t.Fatal("ordinary endpoint request beyond per-client budget was accepted")
	}
	if !limiter.allowWithLimit("192.0.2.11:12345", now, requestsPerMinute) {
		t.Fatal("one client's budget incorrectly blocked a distinct client")
	}
	for i := 0; i < identityHistoryReadsPerMinute; i++ {
		if !readLimiter.allowWithLimit("192.0.2.10:12345", now, identityHistoryReadsPerMinute) {
			t.Fatalf("identity-history read %d of scoped budget was rejected", i+1)
		}
	}
	if readLimiter.allowWithLimit("192.0.2.10:12345", now, identityHistoryReadsPerMinute) {
		t.Fatal("identity-history read beyond scoped budget was accepted")
	}
	if !limiter.allow("192.0.2.10:12345", now.Add(time.Minute)) {
		t.Fatal("per-client budget did not reset after its window")
	}
	if requestsPerMinute != 120 || identityHistoryReadsPerMinute != 1200 || identityHistoryBytesPerMinute != 64<<20 {
		t.Fatalf("ordinary/read/byte budgets=%d/%d/%d, want 120 requests, 1200 reads and 64 MiB per minute", requestsPerMinute, identityHistoryReadsPerMinute, identityHistoryBytesPerMinute)
	}
}

func TestIdentityHistoryReadByteBudgetIsPerClientAndWindowed(t *testing.T) {
	limiter := &requestLimiter{buckets: map[string]rateBucket{}}
	now := time.Unix(1_800_000_000, 0)
	if !limiter.allowBytes("192.0.2.10:12345", now, 48, 64) {
		t.Fatal("first response should fit the byte budget")
	}
	if limiter.allowBytes("192.0.2.10:12345", now, 17, 64) {
		t.Fatal("response exceeding the remaining byte budget was accepted")
	}
	if !limiter.allowBytes("192.0.2.11:12345", now, 64, 64) {
		t.Fatal("one client's byte budget incorrectly blocked a distinct client")
	}
	if !limiter.allowBytes("192.0.2.10:12345", now.Add(time.Minute), 64, 64) {
		t.Fatal("byte budget did not reset after its window")
	}
	if limiter.allowBytes("192.0.2.10:12345", now, -1, 64) {
		t.Fatal("negative response size was accepted")
	}
}
