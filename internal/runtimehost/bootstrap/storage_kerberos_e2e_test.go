package bootstrap

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/plugintrust"
	"github.com/integrated-recorder/core/internal/runtimehost/generation"
	"github.com/integrated-recorder/core/internal/runtimehost/storagecatalog"
	"github.com/integrated-recorder/core/internal/storage"
	"github.com/integrated-recorder/core/internal/storageprocess"
	"github.com/integrated-recorder/core/internal/storageproto"
)

// TestKerberosHandoffHost is started by test_nfs_kerberos.py in a separate
// lab data directory. Only catalog publication and the polling interval are
// controlled by the test. The Host must manage the real recording itself.
func TestKerberosHandoffHost(t *testing.T) {
	if os.Getenv("IR_NFS_HANDOFF_LAB") != "1" {
		t.Skip("requires the isolated NFS Kerberos lab")
	}
	cfg, err := ConfigFromEnv(os.Getenv)
	bin := filepath.Dir(cfg.StorageLocalBinary)
	stage := filepath.Dir(bin)
	if err != nil || runtime.GOOS != "linux" || filepath.Dir(stage) != "/tmp" ||
		!strings.HasPrefix(filepath.Base(stage), "ir-core-ui.") || bin != filepath.Join(stage, "bin") ||
		cfg.DataDir != filepath.Join(stage, "state", "handoff") || !strings.HasPrefix(cfg.ListenAddr, "127.0.0.1:") {
		t.Fatal("invalid lab configuration")
	}
	catalog := &handoverCatalogTransport{providerVersion: "0.2.0", providers: map[string][]byte{}}
	for version, name := range map[string]string{"0.2.0": "provider", "0.2.1": "next"} {
		data, err := os.ReadFile(filepath.Join(bin, name))
		if err != nil || len(data) == 0 {
			t.Fatal("missing pinned provider")
		}
		catalog.providers[version] = data
	}
	cfg.BundleDir = filepath.Join(bin, "initial")
	cfg.BundledHLSBinary = filepath.Join(bin, "integrated-recorder-adapter-hls")
	cfg.PluginRegistryHTTPClient = &http.Client{Transport: catalog}
	cfg.PluginAutoUpdateInterval = time.Second
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	go func() {
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if _, err := os.Stat(filepath.Join(cfg.DataDir, ".offer")); err == nil {
					catalog.mu.Lock()
					catalog.providerVersion = "0.2.1"
					catalog.mu.Unlock()
					return
				}
			}
		}
	}()
	if err := Run(ctx, cfg); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal("lab host failure")
	}
}

// TestKerberosStorageLiveUpgrade runs only inside the disposable NFS/KDC lab.
// The registry and supervisor are fixtures, while the pinned providers,
// Kerberos authentication, storage probes and object I/O use real processes.
func TestKerberosStorageLiveUpgrade(t *testing.T) {
	if os.Getenv("IR_NFS_PROVIDER") == "" {
		t.Skip("requires the isolated NFS Kerberos lab")
	}
	check := func(ok bool, stage string) {
		t.Helper()
		if !ok {
			t.Fatalf("Kerberos storage lab failed at %s", stage)
		}
	}
	check(runtime.GOOS == "linux", "platform")
	root := os.Getenv("IR_NFS_LAB_ROOT")
	mount := os.Getenv("IR_NFS_MOUNT")
	server := os.Getenv("IR_NFS_SERVER")
	export := os.Getenv("IR_NFS_STRICT_EXPORT")
	kdc := os.Getenv("IR_NFS_KDC")
	principal := os.Getenv("IR_NFS_PRINCIPAL")
	passwordFile := os.Getenv("IR_NFS_PASSWORD_FILE")
	paths := []string{os.Getenv("IR_NFS_PROVIDER"), os.Getenv("IR_NFS_NEXT_PROVIDER")}
	check(filepath.Dir(root) == "/tmp" && strings.HasPrefix(filepath.Base(root), "ir-nfsv4.") &&
		filepath.Clean(root) == root && mount == filepath.Join(root, "client") &&
		passwordFile == filepath.Join(root, "password") && export == "/strict" &&
		server != "" && kdc != "" && principal != "", "lab configuration")
	for _, path := range paths {
		check(filepath.IsAbs(path) && filepath.Clean(path) == path, "provider path")
	}
	passwordBytes, err := os.ReadFile(passwordFile)
	check(err == nil, "credential read")
	password := strings.TrimSuffix(string(passwordBytes), "\n")
	check(password != "", "credential present")

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	f := newControllerFixture(t, false)
	c := f.controller
	catalogRoot := filepath.Join(f.root, "runtime", "storage-providers")
	catalog, err := storagecatalog.Open(catalogRoot)
	check(err == nil, "catalog open")
	c.storageCatalog = catalog
	official := plugintrust.NewOfficialRegistry(plugintrust.FirstParty)
	install := func(path, version string) {
		t.Helper()
		data, err := os.ReadFile(path)
		check(err == nil && len(data) > 0, "provider read")
		sum := sha256.Sum256(data)
		artifact, err := catalog.Import(ctx, path, storagecatalog.Expected{
			ID: "nfs", Version: version, ProtocolVersion: storageproto.Version,
			SHA256: hex.EncodeToString(sum[:]), Size: int64(len(data)),
		})
		check(err == nil, "provider import")
		check(catalog.InstallWithAttestation(artifact, official) == nil, "provider admission")
	}
	values := map[string]json.RawMessage{}
	for key, value := range map[string]string{
		"version": "4.1", "security": "krb5p", "server": server,
		"export": export, "username": principal, "kdc": kdc,
	} {
		encoded, err := json.Marshal(value)
		check(err == nil, "configuration encoding")
		values[key] = encoded
	}
	config := storagecatalog.SetConfig{Values: values, Secrets: map[string]string{"password": password}}
	install(paths[0], "0.2.0")
	old, err := catalog.CreateInstalledSet("nfs", config)
	check(err == nil && old.OfficialNFS(), "old official configuration")
	instance, err := catalog.CreateStorageInstance("Kerberos lab", "nfs", old.ID)
	check(err == nil, "instance create")

	oldRuntime, err := storageprocess.StartSet(ctx, catalogRoot, old.ID)
	check(err == nil, "old provider authentication")
	defer oldRuntime.Close()
	oldStore := oldRuntime.ObjectStore()
	capacity := func(objects storage.PhysicalObjectStore) {
		t.Helper()
		telemetry, ok := objects.(interface {
			Capacity(context.Context) (storageproto.Capacity, error)
		})
		check(ok, "capacity interface")
		stats, err := telemetry.Capacity(ctx)
		check(err == nil && stats.Blocks > 0 && stats.BlockSize > 0, "authenticated capacity")
	}
	capacity(oldStore)
	var nonce [16]byte
	_, err = rand.Read(nonce[:])
	check(err == nil, "test object identity")
	key := "recordings/" + hex.EncodeToString(nonce[:]) + "/tracks/main/00000001.m4s"
	body := []byte("isolated Kerberos provider upgrade test object")
	defer func(key string) {
		cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		_ = oldStore.Delete(cleanup, key)
	}(key)
	info, err := oldStore.Put(ctx, key, bytes.NewReader(body), int64(len(body)))
	digest := sha256.Sum256(body)
	check(err == nil && info.SHA256 == hex.EncodeToString(digest[:]), "old provider write")
	read := func(objects storage.PhysicalObjectStore) {
		t.Helper()
		reader, info, err := objects.Open(ctx, key)
		check(err == nil && reader != nil, "object open")
		data, readErr := io.ReadAll(io.LimitReader(reader, int64(len(body))+1))
		closeErr := reader.Close()
		check(readErr == nil && closeErr == nil && bytes.Equal(data, body) &&
			info.SHA256 == hex.EncodeToString(digest[:]), "object readback")
	}
	read(oldStore)
	active := f.registry.Snapshot().Generations[f.registry.Snapshot().ActiveGenerationID]
	check(c.activateStorageGeneration(ctx, active, old.ID, instance.ID) == nil, "initial generation")
	before := f.registry.Snapshot()
	source := before.Generations[before.ActiveGenerationID]
	lease := generation.Lease{RecordingID: strings.Repeat("e", 32), EngineGeneration: source.ID,
		WorkerInstance: strings.Repeat("c", 32), StartedAt: time.Now().UTC()}
	check(f.registry.PinRecording(lease) == nil, "simulated lease pin")
	install(paths[1], "0.2.1")
	changed, err := c.reconcileLiveStorageUpdateLocked(ctx)
	check(err == nil && changed, "compatible promotion")
	after := f.registry.Snapshot()
	target := after.Generations[after.ActiveGenerationID]
	check(target.ID != source.ID && target.StorageInstanceID == instance.ID &&
		target.StorageProviderSetID != old.ID && after.Generations[source.ID].StorageProviderSetID == old.ID &&
		after.Leases[lease.RecordingID].EngineGeneration == source.ID &&
		c.liveStorageCompatible(source, target), "generation and lease pins")
	next, err := catalog.LoadSet(target.StorageProviderSetID)
	check(err == nil && next.Artifact.Version == "0.2.1" && next.OfficialNFS(), "new official pin")
	newRuntime, err := storageprocess.StartSet(ctx, catalogRoot, next.ID)
	check(err == nil, "new provider authentication")
	defer newRuntime.Close()
	newStore := newRuntime.ObjectStore()
	capacity(newStore)
	read(newStore)
	changed, err = c.reconcileLiveStorageUpdateLocked(ctx)
	check(err == nil && !changed && f.registry.Snapshot().ActiveGenerationID == target.ID, "idempotent promotion")

	// Preparing a password edit must not implicitly activate it during a
	// later automatic update pass. The intentionally invalid password is
	// never sent to the KDC.
	pendingConfig := storagecatalog.SetConfig{Values: values, Secrets: map[string]string{"password": password + "-pending"}}
	pending, err := catalog.CreateInstalledSet("nfs", pendingConfig)
	check(err == nil, "pending configuration")
	check(catalog.UpdateStorageInstanceSet(instance.ID, pending.ID) == nil, "pending selection")
	changed, err = c.reconcileLiveStorageUpdateLocked(ctx)
	check(err == nil && !changed && f.registry.Snapshot().ActiveGenerationID == target.ID, "pending credential edit refused")
	current, err := catalog.LoadStorageInstance(instance.ID)
	check(err == nil && current.DesiredSetID == pending.ID, "pending selection retained")
	read(oldStore)
	read(newStore)
	// A new-version write must also be readable by the still-pinned old
	// provider while its simulated recording lease remains in place.
	key += ".new"
	body = []byte("isolated new-provider write")
	digest = sha256.Sum256(body)
	defer func(key string) {
		cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		_ = oldStore.Delete(cleanup, key)
	}(key)
	info, err = newStore.Put(ctx, key, bytes.NewReader(body), int64(len(body)))
	check(err == nil && info.SHA256 == hex.EncodeToString(digest[:]), "new provider write")
	read(newStore)
	read(oldStore)
}
