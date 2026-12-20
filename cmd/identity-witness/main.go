// Command identity-witness serves the independent freshness witness over
// HTTPS. Signing-key provisioning is intentionally an explicit offline mode.
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/integrated-recorder/core/internal/identitywitness"
	"github.com/integrated-recorder/core/internal/witnessservice"
)

const maxSigningKeyFileBytes = 4096

type options struct {
	listen     string
	dataDir    string
	signingKey string
	tlsCert    string
	tlsKey     string
	generate   bool
}

func main() {
	interactive := false
	stdinInfo, stdinErr := os.Stdin.Stat()
	stdoutInfo, stdoutErr := os.Stdout.Stat()
	if stdinErr == nil && stdoutErr == nil {
		interactive = stdinInfo.Mode()&os.ModeCharDevice != 0 && stdoutInfo.Mode()&os.ModeCharDevice != 0
	}
	if err := runWithInput(os.Args[1:], os.Stdin, os.Stdout, os.Stderr, interactive); err != nil {
		message := "operation failed"
		if len(os.Args) > 1 && (os.Args[1] == "backup-inventory" || os.Args[1] == "verify-restore") {
			message = inventoryFailure(err)
		}
		fmt.Fprintln(os.Stderr, "identity-witness:", message)
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	return runWithInput(args, strings.NewReader(""), stdout, stderr, false)
}

func runWithInput(args []string, stdin io.Reader, stdout, stderr io.Writer, interactive bool) error {
	if len(args) > 0 && (args[0] == "backup-inventory" || args[0] == "verify-restore") {
		return runInventory(args, stdout)
	}
	if len(args) > 0 && args[0] == "approve-transition" {
		return runApproveTransition(args[1:], stdin, stdout, stderr, interactive)
	}
	fs := flag.NewFlagSet("identity-witness", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var opts options
	fs.StringVar(&opts.listen, "listen", envOr("IR_WITNESS_LISTEN", "127.0.0.1:9443"), "HTTPS listen address")
	fs.StringVar(&opts.dataDir, "data-dir", os.Getenv("IR_WITNESS_DATA_DIR"), "absolute private witness data directory")
	fs.StringVar(&opts.signingKey, "signing-key", os.Getenv("IR_WITNESS_SIGNING_KEY"), "Ed25519 PKCS8 PEM signing key file")
	fs.StringVar(&opts.tlsCert, "tls-cert", os.Getenv("IR_WITNESS_TLS_CERT"), "HTTPS server certificate PEM")
	fs.StringVar(&opts.tlsKey, "tls-key", os.Getenv("IR_WITNESS_TLS_KEY"), "HTTPS server TLS private key PEM")
	fs.BoolVar(&opts.generate, "generate-key", false, "offline: create a new signing key at --signing-key")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected arguments")
	}
	if opts.generate {
		if strings.TrimSpace(opts.signingKey) == "" {
			return errors.New("signing key path required")
		}
		public, err := generateSigningKey(opts.signingKey)
		if err != nil {
			return err
		}
		id, err := identitywitness.KeyID(public)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(stdout, "public_key=%s\nkey_id=%s\n", base64.RawURLEncoding.EncodeToString(public), id)
		return err
	}
	if strings.TrimSpace(opts.dataDir) == "" || strings.TrimSpace(opts.signingKey) == "" || strings.TrimSpace(opts.tlsCert) == "" || strings.TrimSpace(opts.tlsKey) == "" || strings.TrimSpace(opts.listen) == "" {
		return errors.New("server configuration is incomplete")
	}
	if err := validatePrivateDataDir(opts.dataDir); err != nil {
		return err
	}
	privateKey, err := loadSigningKey(opts.signingKey)
	if err != nil {
		return err
	}
	service, err := witnessservice.Open(opts.dataDir, privateKey)
	if err != nil {
		return errors.New("witness durable state is unavailable")
	}
	tlsCertificate, err := loadTLSCertificate(opts.tlsCert, opts.tlsKey)
	if err != nil {
		return err
	}
	server := &http.Server{
		Addr: opts.listen, Handler: newHandler(service),
		TLSConfig:         serverTLSConfig(tlsCertificate),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       45 * time.Second,
		WriteTimeout:      45 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.ListenAndServeTLS("", "") }()
	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			return errors.New("HTTPS server shutdown failed")
		}
		if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
			return errors.New("HTTPS server stopped unexpectedly")
		}
		return nil
	case err := <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return errors.New("HTTPS server failed")
	}
}

func newHandler(service *witnessservice.Service) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/v1/", service.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, "ready\n")
		}
	})
	return mux
}

func validatePrivateDataDir(path string) error {
	if strings.TrimSpace(path) == "" || !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return errors.New("data directory must be an absolute clean path")
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 {
		return errors.New("data directory must be an existing private directory")
	}
	return nil
}

func loadSigningKey(path string) (ed25519.PrivateKey, error) {
	if strings.TrimSpace(path) == "" || !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, errors.New("signing key path must be absolute")
	}
	file, err := openRegularNoFollow(path, 0600)
	if err != nil {
		return nil, errors.New("signing key must be a regular non-symlink 0600 file")
	}
	defer file.Close()
	contents, err := io.ReadAll(io.LimitReader(file, maxSigningKeyFileBytes+1))
	if err != nil || len(contents) == 0 || len(contents) > maxSigningKeyFileBytes {
		return nil, errors.New("signing key is malformed")
	}
	block, rest := pem.Decode(contents)
	if block == nil || block.Type != "PRIVATE KEY" || len(block.Headers) != 0 || len(strings.TrimSpace(string(rest))) != 0 || strings.TrimSpace(string(contents)) != strings.TrimSpace(string(pem.EncodeToMemory(block))) {
		return nil, errors.New("signing key is malformed")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, errors.New("signing key is malformed")
	}
	privateKey, ok := parsed.(ed25519.PrivateKey)
	if !ok || len(privateKey) != ed25519.PrivateKeySize {
		return nil, errors.New("signing key must be Ed25519")
	}
	derived := ed25519.NewKeyFromSeed(privateKey[:ed25519.SeedSize])
	if !bytesEqual(derived, privateKey) {
		return nil, errors.New("signing key is inconsistent")
	}
	return append(ed25519.PrivateKey(nil), privateKey...), nil
}

func generateSigningKey(path string) (ed25519.PublicKey, error) {
	if strings.TrimSpace(path) == "" || !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, errors.New("signing key path must be absolute")
	}
	dir := filepath.Dir(path)
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("signing key parent must be an existing directory")
	}
	if _, err := os.Lstat(path); err == nil {
		return nil, errors.New("signing key already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, errors.New("signing key path is unavailable")
	}
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, errors.New("signing key generation failed")
	}
	der, err := x509.MarshalPKCS8PrivateKey(privateKey)
	if err != nil {
		return nil, errors.New("signing key encoding failed")
	}
	encoded := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	temporary, err := os.CreateTemp(dir, ".identity-witness-key-*")
	if err != nil {
		return nil, errors.New("signing key creation failed")
	}
	tempPath := temporary.Name()
	defer os.Remove(tempPath)
	if err := temporary.Chmod(0600); err != nil {
		temporary.Close()
		return nil, errors.New("signing key permissions could not be set")
	}
	if _, err := temporary.Write(encoded); err != nil {
		temporary.Close()
		return nil, errors.New("signing key write failed")
	}
	if err := temporary.Sync(); err != nil {
		temporary.Close()
		return nil, errors.New("signing key sync failed")
	}
	if err := temporary.Close(); err != nil {
		return nil, errors.New("signing key close failed")
	}
	if err := os.Link(tempPath, path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return nil, errors.New("signing key already exists")
		}
		return nil, errors.New("signing key publication failed")
	}
	directory, err := os.Open(dir)
	if err != nil {
		return nil, errors.New("signing key directory sync failed")
	}
	defer directory.Close()
	if err := directory.Sync(); err != nil {
		return nil, errors.New("signing key directory sync failed")
	}
	return append(ed25519.PublicKey(nil), publicKey...), nil
}

func validateTLSFiles(certPath, keyPath string) error {
	_, err := loadTLSCertificate(certPath, keyPath)
	return err
}

func loadTLSCertificate(certPath, keyPath string) (tls.Certificate, error) {
	certPEM, err := readRegularNoFollow(certPath, 4<<20, 0)
	if err != nil {
		return tls.Certificate{}, errors.New("TLS certificate must be a regular non-symlink file")
	}
	keyPEM, err := readRegularNoFollow(keyPath, 1<<20, 0600)
	if err != nil {
		return tls.Certificate{}, errors.New("TLS private key must be a regular non-symlink 0600 file")
	}
	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return tls.Certificate{}, errors.New("TLS certificate and key are invalid or do not match")
	}
	return certificate, nil
}

func serverTLSConfig(certificate tls.Certificate) *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{certificate}}
}

// openRegularNoFollow uses O_NOFOLLOW (available on supported Darwin/Linux
// hosts) and compares the opened descriptor with the earlier Lstat result.
// This rejects both a symlink at open time and a regular-file replacement
// between the metadata check and descriptor open.
func openRegularNoFollow(path string, requiredMode os.FileMode) (*os.File, error) {
	if strings.TrimSpace(path) == "" || !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, errors.New("invalid file path")
	}
	before, err := os.Lstat(path)
	if err != nil || !before.Mode().IsRegular() || before.Mode()&os.ModeSymlink != 0 || (requiredMode != 0 && before.Mode().Perm() != requiredMode) {
		return nil, errors.New("file type or mode is invalid")
	}
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, errors.New("file open failed")
	}
	after, err := file.Stat()
	if err != nil || !after.Mode().IsRegular() || !os.SameFile(before, after) || (requiredMode != 0 && after.Mode().Perm() != requiredMode) {
		file.Close()
		return nil, errors.New("file changed during open")
	}
	return file, nil
}

func readRegularNoFollow(path string, limit int64, requiredMode os.FileMode) ([]byte, error) {
	file, err := openRegularNoFollow(path, requiredMode)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	contents, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil || len(contents) == 0 || int64(len(contents)) > limit {
		return nil, errors.New("file contents are invalid")
	}
	return contents, nil
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	var diff byte
	for i := range a {
		diff |= a[i] ^ b[i]
	}
	return diff == 0
}

func envOr(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}
