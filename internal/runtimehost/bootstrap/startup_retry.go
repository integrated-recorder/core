package bootstrap

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"time"
)

// This advisory counter lives on local management storage. It is deliberately
// outside the generation registry: it cannot change selection or ownership.
func engineRetry(ctx context.Context, dataDir, commit string) (func(bool), error) {
	if !imageBundleUpgradeCommitPattern.MatchString(commit) {
		return func(bool) {}, nil
	}
	dir := filepath.Join(dataDir, "runtime", "state")
	path := filepath.Join(dir, "engine-retry-"+commit)
	count := int64(0)
	if info, err := os.Lstat(path); err == nil && info.Mode().IsRegular() && info.Size() > 0 {
		count = min(info.Size(), 6)
		delay := min(time.Duration(1<<(count-1))*15*time.Second, 5*time.Minute)
		remaining := min(delay, time.Until(info.ModTime().Add(delay)))
		if remaining > 0 {
			slog.Warn("engine_startup_backoff", "failures", count, "delay_seconds", remaining.Seconds())
			timer := time.NewTimer(remaining)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-timer.C:
			}
		} else if time.Since(info.ModTime()) > time.Hour {
			count = 0
		}
	}
	return func(success bool) {
		if success {
			_ = os.Remove(path)
			return
		}
		if ctx.Err() != nil {
			return
		}
		f, err := os.CreateTemp(dir, ".retry-*")
		if err != nil {
			return
		}
		defer os.Remove(f.Name())
		_, err = f.Write(make([]byte, min(count+1, 6)))
		if closeErr := f.Close(); err == nil && closeErr == nil {
			_ = os.Rename(f.Name(), path)
		}
	}, nil
}
