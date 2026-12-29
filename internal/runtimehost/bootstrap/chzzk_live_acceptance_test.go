package bootstrap

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/cookiejar"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/acquire"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/runtimehost/httpapi"
)

// This opt-in acceptance test uses the official Registry and actual public
// CHZZK services. No test transport or fixture adapter is used.
func TestOfficialCHZZKPublicLiveAcceptance(t *testing.T) {
	if os.Getenv("IR_RUN_PUBLIC_CHZZK_ACCEPTANCE") != "1" {
		t.Skip("public CHZZK acceptance requires explicit opt-in")
	}
	module := findRuntimeE2EModuleRoot(t)
	root := newRuntimeE2ETempDir(t)
	bin := filepath.Join(root, "bin")
	bundle := filepath.Join(root, "bundle")
	data := filepath.Join(root, "data")
	for _, dir := range []string{bin, bundle, data} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { makeRuntimeE2ETreeWritable(data) })
	build := func(name, pkg, flags string) string {
		output := filepath.Join(bin, name)
		args := []string{"build", "-o", output}
		if flags != "" {
			args = append(args, "-ldflags", flags)
		}
		args = append(args, pkg)
		runBuildCommand(t, module, 4*time.Minute, args...)
		return output
	}
	identity := func(args ...string) string {
		cmd := exec.Command("git", args...)
		cmd.Dir = module
		out, err := cmd.Output()
		if err != nil {
			t.Fatal("cannot read Git build identity")
		}
		return strings.TrimSpace(string(out))
	}
	commit := identity("rev-parse", "HEAD")
	buildTime := identity("show", "-s", "--format=%cI", "HEAD")
	if !regexp.MustCompile(`^[0-9a-f]{40}$`).MatchString(commit) {
		t.Fatal("invalid Git commit")
	}
	flags := "-X github.com/integrated-recorder/core/internal/buildinfo.version=0.2.0-dev.g" + commit +
		" -X github.com/integrated-recorder/core/internal/buildinfo.commit=" + commit +
		" -X github.com/integrated-recorder/core/internal/buildinfo.buildTime=" + buildTime +
		" -X github.com/integrated-recorder/core/internal/buildinfo.releaseChannel=prerelease"
	control := build("control-plane", "./cmd/control-plane", flags)
	engine := build("recorder-engine", "./cmd/recorder-engine", flags)
	hls := build("integrated-recorder-adapter-hls", "./cmd/adapters/hls", flags)
	storage := build("storage.local", "./cmd/storage-local", flags)
	copyRuntimeArtifact(t, control, filepath.Join(bundle, "control-plane"), 0555)
	copyRuntimeArtifact(t, engine, filepath.Join(bundle, "recorder-engine"), 0555)
	hostFlags := flags + " -X github.com/integrated-recorder/core/internal/runtimehost/bootstrap.defaultBundleDir=" + bundle +
		" -X github.com/integrated-recorder/core/internal/runtimehost/bootstrap.defaultBundledHLSBinary=" + hls
	host := build("runtime-host", "./cmd/runtime-host", hostFlags)
	addr := reserveRuntimeAddress(t)
	cmd := exec.Command(host)
	cmd.Env = minimalRuntimeE2EEnv([]string{"DATA_DIR=" + data, "ADDR=" + addr, "IR_STORAGE_LOCAL_PLUGIN=" + storage})
	// Never print host output or HTTP response bodies, which may contain
	// signed playback URLs or other transient credentials.
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	process := &runtimeHostProcess{command: cmd, done: make(chan struct{})}
	if err := cmd.Start(); err != nil {
		t.Fatal("could not start isolated Runtime Host")
	}
	go func() { process.err = cmd.Wait(); close(process.done) }()
	t.Cleanup(func() { stopRuntimeHostProcess(process) })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	base := "http://" + addr
	client, _ := setupRuntimeAcceptanceOwner(t, base, process)
	status := waitRuntimeStatus(t, ctx, client, base, func(s httpapi.Status) bool {
		return s.ActiveControl != nil && s.DefaultEngine != nil
	}, process)
	initial := status.DefaultEngine.ID
	var plugins httpapi.PluginStatus
	code, err := requestRuntimeJSON(client, base, http.MethodPost, httpapi.PluginsEndpoint+"/refresh", map[string]any{}, &plugins)
	if err != nil || code != http.StatusOK || plugins.State != "ready" {
		t.Fatalf("official Registry refresh failed (HTTP %d)", code)
	}
	var version string
	for _, p := range plugins.Plugins {
		if p.ID == "chzzk" {
			version = p.AvailableVersion
		}
	}
	if version != "0.1.2" {
		t.Fatal("official Registry does not offer CHZZK 0.1.2")
	}
	code, err = requestRuntimeJSON(client, base, http.MethodPost, httpapi.PluginsEndpoint+"/chzzk/install", map[string]any{}, &plugins)
	if err != nil || code != http.StatusOK || !pluginStatusHasVersion(plugins, "chzzk", version) {
		t.Fatalf("official CHZZK install failed (HTTP %d)", code)
	}
	status = waitRuntimeStatus(t, ctx, client, base, func(s httpapi.Status) bool {
		return s.DefaultEngine != nil && s.DefaultEngine.ID != initial
	}, process)
	snap := readRuntimeGenerationSnapshot(t, data)
	if snap.Generations[status.DefaultEngine.ID].AdapterSetID == "" {
		t.Fatal("activated generation has no adapter set")
	}
	var adapters []struct {
		Descriptor *struct {
			ID      string `json:"id"`
			Version string `json:"version"`
		} `json:"descriptor"`
		Trust *struct {
			Provenance string `json:"provenance"`
			Authority  string `json:"authority"`
			Publisher  string `json:"publisher"`
			Reviewed   bool   `json:"reviewed"`
		} `json:"trust"`
	}
	code, err = requestRuntimeJSON(client, base, http.MethodGet, "/api/adapters", nil, &adapters)
	if err != nil || code != http.StatusOK {
		t.Fatalf("active adapter projection failed (HTTP %d)", code)
	}
	active := false
	for _, adapter := range adapters {
		if adapter.Descriptor != nil && adapter.Descriptor.ID == "chzzk" && adapter.Descriptor.Version == version &&
			adapter.Trust != nil && adapter.Trust.Provenance == "registry" && adapter.Trust.Authority == "official" &&
			adapter.Trust.Publisher == "first_party" && adapter.Trust.Reviewed {
			active = true
		}
	}
	if !active {
		t.Fatal("active CHZZK adapter lacks expected official Registry identity and trust")
	}
	t.Log("Official Registry refreshed; CHZZK artifact verified, installed and activated")
	var config struct {
		Secrets map[string]struct {
			Configured bool `json:"configured"`
		} `json:"secrets"`
	}
	code, err = requestRuntimeJSON(client, base, http.MethodGet, "/api/adapters/chzzk/config", nil, &config)
	if err != nil || code != http.StatusOK {
		t.Fatal("CHZZK configuration unavailable")
	}
	for _, key := range []string{"NID_AUT", "NID_SES"} {
		if field, ok := config.Secrets[key]; !ok || field.Configured {
			t.Fatal("expected unconfigured CHZZK secret field")
		}
	}
	t.Log("CHZZK 0.1.2 session fields present and anonymous")
	channel := discoverPublicCHZZKChannel(t, ctx)
	var recording domain.Recording
	channelURL := "https://chzzk.naver.com/" + channel + "/videos?videoType=&sortType=LATEST&page=1"
	code, err = requestRuntimeJSON(client, base, http.MethodPost, "/api/recordings", map[string]any{
		"adapter_id": "chzzk", "input": map[string]string{"channel": channelURL},
		"preview_mode": "disabled", "check_active": true,
	}, &recording)
	if err != nil || code != http.StatusCreated || recording.ID == "" {
		t.Fatalf("public CHZZK recording creation failed (HTTP %d)", code)
	}
	defer func() {
		if !t.Failed() {
			return
		}
		var result domain.Recording
		_, _ = requestRuntimeJSON(client, base, http.MethodPost, "/api/recordings/"+recording.ID+"/stop", map[string]any{}, &result)
	}()
	if strings.TrimSpace(recording.Title) == "" {
		t.Fatal("recording did not receive a public title")
	}
	t.Log("Channel videos URL accepted and recording titled without a manual title")
	// Pasting the public channel again must identify this broadcast, without
	// creating another recording or publishing a channel/session URL in CI.
	var preview struct {
		State  string `json:"state"`
		Active *struct {
			ID         string `json:"id"`
			Confidence string `json:"confidence"`
		} `json:"active_recording"`
	}
	code, err = requestRuntimeJSON(client, base, http.MethodPost, "/api/adapters/chzzk/preview",
		map[string]any{"input": map[string]string{"channel": channel}}, &preview)
	if err != nil || code != http.StatusOK || preview.State != "live" || preview.Active == nil ||
		preview.Active.ID != recording.ID || preview.Active.Confidence != "broadcast" {
		t.Fatalf("public CHZZK preview did not identify the active broadcast (HTTP %d)", code)
	}
	t.Log("Public CHZZK preview identified the existing recording by broadcast")
	// Subscribe through the public Runtime Host proxy while capture is active.
	// Require a newly archived segment after the initial SSE snapshot.
	verifyPublicCHZZKSegmentStream(t, ctx, client, base, recording.ID)
	deadline := time.Now().Add(3 * time.Minute)
	for time.Now().Before(deadline) {
		detail, code, err := getRuntimeRecordingDetail(client, base, recording.ID)
		if err == nil && code == http.StatusOK && detail.SegmentCount >= 3 {
			var stopped domain.Recording
			code, err = requestRuntimeJSON(client, base, http.MethodPost, "/api/recordings/"+recording.ID+"/stop", map[string]any{}, &stopped)
			if err != nil || code != http.StatusOK {
				t.Fatalf("stop failed (HTTP %d)", code)
			}
			for until := time.Now().Add(30 * time.Second); time.Now().Before(until); {
				final, code, err := getRuntimeRecordingDetail(client, base, recording.ID)
				if err == nil && code == http.StatusOK && final.State == domain.StateStopped && final.SegmentCount >= 3 {
					t.Logf("Public CHZZK recording finalized with %d archived segments", final.SegmentCount)
					return
				}
				time.Sleep(time.Second)
			}
			t.Fatal("recording did not finalize")
		}
		time.Sleep(time.Second)
	}
	t.Fatal("public CHZZK recording did not archive three segments within deadline")
}

// The Control Plane rotates streams after 20 seconds. Reconnect through the
// Host when it closes and require two events on the same connection.
// Never print event bodies, request errors, or playback URLs.
func verifyPublicCHZZKSegmentStream(t *testing.T, parent context.Context, client *http.Client, base, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 150*time.Second)
	defer cancel()
	streamClient := *client
	streamClient.Timeout = 35 * time.Second
	for ctx.Err() == nil {
		var baseline, baselineRevision uint64
		initialized := false
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/recordings/"+id+"/acquisition-flow?stream=1", nil)
		if err != nil {
			t.Fatal("cannot create acquisition stream request")
		}
		req.Header.Set("Accept", "text/event-stream")
		resp, err := streamClient.Do(req)
		if err != nil {
			t.Fatal("acquisition stream connection failed")
		}
		if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
			_ = resp.Body.Close()
			t.Fatalf("acquisition stream unavailable (HTTP %d)", resp.StatusCode)
		}
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 4096), 4<<20)
		received := false
		for scanner.Scan() {
			line := scanner.Text()
			if !strings.HasPrefix(line, "data: ") {
				continue
			}
			var view acquire.AcquisitionFlowSnapshot
			if json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &view) != nil ||
				view.RecordingID != id || view.FlowRevision == 0 || view.StateRevision == 0 ||
				view.Actors == nil || (!initialized && (view.Segments == nil || view.FlowEpoch == "")) {
				_ = resp.Body.Close()
				t.Fatal("invalid acquisition stream event")
			}
			received = true
			if view.Segments == nil {
				continue
			} // Progress-only delta.
			var highest uint64
			for _, segment := range view.Segments {
				if segment.TrackID != "main" || segment.PresentationOrdinal == 0 {
					_ = resp.Body.Close()
					t.Fatal("invalid acquisition stream segment coordinate")
				}
				if segment.PresentationOrdinal > highest {
					highest = segment.PresentationOrdinal
				}
				if initialized && view.FlowRevision > baselineRevision && segment.PresentationOrdinal > baseline &&
					segment.State == "present" && segment.Observed {
					_ = resp.Body.Close()
					t.Log("Runtime Host SSE delivered a newly archived public CHZZK segment")
					return
				}
			}
			if !initialized {
				baseline, baselineRevision, initialized = highest, view.FlowRevision, true
			}
		}
		_ = resp.Body.Close()
		if !received || scanner.Err() != nil {
			t.Fatal("acquisition stream closed without a valid event")
		}
		select {
		case <-ctx.Done():
		case <-time.After(250 * time.Millisecond):
		}
	}
	t.Fatal("no new archived public CHZZK segment arrived through the acquisition stream")
}

// setupRuntimeAcceptanceOwner performs the public setup flow against a private
// test Host. The optional browser uses a second normal session for that Owner.
func setupRuntimeAcceptanceOwner(t *testing.T, base string, process *runtimeHostProcess) (*http.Client, string) {
	t.Helper()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal("cannot create isolated cookie jar")
	}
	authTransport := &acceptanceAuthTransport{base: http.DefaultTransport, origin: base}
	client := &http.Client{Timeout: 30 * time.Second, Jar: jar, Transport: authTransport}
	// Wait for the Host setup endpoint before using the normal Owner bootstrap.
	ready := false
	for until := time.Now().Add(40 * time.Second); time.Now().Before(until); {
		resp, err := client.Get(base + "/api/setup/status")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				ready = true
				break
			}
		}
		select {
		case <-process.done:
			t.Fatal("Runtime Host exited before setup")
		default:
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !ready {
		t.Fatal("Runtime Host setup endpoint did not become ready")
	}
	var auth struct {
		Authenticated bool   `json:"authenticated"`
		CSRF          string `json:"csrf_token"`
	}
	var password [24]byte
	rand.Read(password[:])
	code, err := requestRuntimeJSON(client, base, http.MethodPost, "/api/auth/bootstrap",
		map[string]string{"login": "acceptance-owner", "password": hex.EncodeToString(password[:])}, &auth)
	if err != nil || code != http.StatusOK || !auth.Authenticated || auth.CSRF == "" {
		t.Fatalf("Owner bootstrap failed (HTTP %d)", code)
	}
	authTransport.csrf = auth.CSRF
	for _, path := range []string{"/api/setup/begin", "/api/setup/storage-test", "/api/setup/complete"} {
		var setup map[string]any
		code, err = requestRuntimeJSON(client, base, http.MethodPost, path, map[string]any{}, &setup)
		if err != nil || code != http.StatusOK {
			t.Fatalf("Owner setup %s failed (HTTP %d)", path, code)
		}
		if path == "/api/setup/storage-test" && (setup["capacity_known"] != true || setup["total_bytes"] == nil || setup["used_bytes"] == nil || setup["free_bytes"] == nil) {
			t.Fatal("setup capacity missing")
		}
	}
	return client, hex.EncodeToString(password[:])
}

// acceptanceAuthTransport follows the same Origin and CSRF requirements as
// the browser client. Credentials and tokens are never written to logs.
type acceptanceAuthTransport struct {
	base   http.RoundTripper
	origin string
	csrf   string
}

func (a *acceptanceAuthTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	copy := req.Clone(req.Context())
	copy.Header = req.Header.Clone()
	if copy.Method != http.MethodGet && copy.Method != http.MethodHead {
		copy.Header.Set("Origin", a.origin)
		if a.csrf != "" {
			copy.Header.Set("X-CSRF-Token", a.csrf)
		}
	}
	return a.base.RoundTrip(copy)
}

func discoverPublicCHZZKChannel(t *testing.T, ctx context.Context) string {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.chzzk.naver.com/service/v1/lives?size=20", nil)
	if err != nil {
		t.Fatal("cannot construct CHZZK discovery request")
	}
	req.Header.Set("User-Agent", "Mozilla/5.0")
	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal("public CHZZK discovery unavailable on runner")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("public CHZZK discovery unavailable (HTTP %d)", resp.StatusCode)
	}
	var listing struct {
		Content struct {
			Data []struct {
				Adult     *bool  `json:"adult"`
				LiveTitle string `json:"liveTitle"`
				ChannelID string `json:"channelId"`
				Channel   struct {
					ID string `json:"channelId"`
				} `json:"channel"`
			} `json:"data"`
		} `json:"content"`
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&listing) != nil {
		t.Fatal("invalid public CHZZK listing")
	}
	valid := regexp.MustCompile("^[0-9a-fA-F]{32}$")
	for _, item := range listing.Content.Data {
		if item.Adult == nil || *item.Adult || strings.TrimSpace(item.LiveTitle) == "" {
			continue
		}
		if valid.MatchString(item.ChannelID) {
			return item.ChannelID
		}
		if valid.MatchString(item.Channel.ID) {
			return item.Channel.ID
		}
	}
	t.Fatal("no public CHZZK live channel available on runner")
	return ""
}
