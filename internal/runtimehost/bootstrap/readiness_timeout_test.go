package bootstrap

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/runtimehost/supervisor"
)

func TestEngineReadyTimeoutConfiguration(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  time.Duration
		valid bool
	}{
		{"", 600 * time.Second, true},
		{"1", time.Second, true},
		{"1800", 1800 * time.Second, true},
		{"0", 0, false},
		{"1801", 0, false},
		{"-1", 0, false},
		{"1.5", 0, false},
		{"999999999999999999999999", 0, false},
	} {
		t.Run(tc.value, func(t *testing.T) {
			config, err := ConfigFromEnv(func(key string) string {
				if key == "IR_ENGINE_READY_TIMEOUT_SECONDS" {
					return tc.value
				}
				return ""
			})
			if (err == nil) != tc.valid {
				t.Fatalf("ConfigFromEnv(%q) error = %v", tc.value, err)
			}
			if tc.valid && (config.EngineReadyWait != tc.want || config.ControlReadyWait != 45*time.Second) {
				t.Fatalf("unexpected readiness budgets: engine=%v control=%v", config.EngineReadyWait, config.ControlReadyWait)
			}
		})
	}
}

type waitingReadinessChild struct{ done chan struct{} }

func (c waitingReadinessChild) Done() <-chan struct{}    { return c.done }
func (waitingReadinessChild) Err() error                 { return nil }
func (waitingReadinessChild) Stop(context.Context) error { return nil }
func (waitingReadinessChild) Kill() error                { return nil }

func TestReadinessUsesRoleSpecificDeadline(t *testing.T) {
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(token, make([]byte, 32), 0600); err != nil {
		t.Fatal(err)
	}
	id := strings.Repeat("1", 32)
	r := newProcessReadiness(150*time.Millisecond, 20*time.Millisecond)
	for _, role := range []supervisor.Role{supervisor.RoleControl, supervisor.RoleEngine} {
		r.register(id, role, filepath.Join(dir, "missing.sock"), token)
		start := time.Now()
		err := r.WaitReady(context.Background(), supervisor.ProcessSpec{GenerationID: id, Role: role}, waitingReadinessChild{make(chan struct{})})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%s readiness: %v", role, err)
		}
		if role == supervisor.RoleEngine && time.Since(start) < 100*time.Millisecond {
			t.Fatal("Engine used the shorter Control deadline")
		}
	}
}

func TestStartupOperationTimeoutIncludesEngineBudget(t *testing.T) {
	c := updateController{config: Config{EngineReadyWait: 600 * time.Second}, operationTimeout: 2 * time.Minute}
	if got := c.startupOperationTimeout(); got != 12*time.Minute {
		t.Fatalf("startup operation timeout = %v", got)
	}
}

func TestEngineRetrySurvivesRestartAndResets(t *testing.T) {
	data := t.TempDir()
	if err := os.MkdirAll(filepath.Join(data, "runtime", "state"), 0700); err != nil {
		t.Fatal(err)
	}
	commit := strings.Repeat("a", 40)
	finish, err := engineRetry(context.Background(), data, commit)
	if err != nil {
		t.Fatal(err)
	}
	finish(false)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = engineRetry(ctx, data, commit); !errors.Is(err, context.Canceled) {
		t.Fatal("failed startup did not back off")
	}
	if _, err = engineRetry(ctx, data, strings.Repeat("b", 40)); err != nil {
		t.Fatal("rollback was delayed")
	}
	finish(true)
	if _, err = engineRetry(ctx, data, commit); err != nil {
		t.Fatal("backoff not cleared")
	}
}
