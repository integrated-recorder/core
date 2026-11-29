package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/identitywitness"
	"github.com/integrated-recorder/core/internal/witnessservice"
)

func TestOfflineKeyGenerationIsAtomicPrivateAndRefusesOverwrite(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "witness.pem")
	var stdout, stderr bytes.Buffer
	if err := run([]string{"--generate-key", "--signing-key", keyPath}, &stdout, &stderr); err != nil {
		t.Fatalf("generate key: %v", err)
	}
	info, err := os.Lstat(keyPath)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		t.Fatalf("generated key mode/type: info=%v err=%v", info, err)
	}
	private, err := loadSigningKey(keyPath)
	if err != nil {
		t.Fatalf("load generated key: %v", err)
	}
	public := private.Public().(ed25519.PublicKey)
	id, err := identitywitness.KeyID(public)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout.String(), "public_key=") || !strings.Contains(stdout.String(), "key_id="+id) || strings.Contains(stdout.String(), "PRIVATE KEY") || stderr.Len() != 0 {
		t.Fatalf("offline output was not limited to public identity: stdout=%q stderr=%q", stdout.String(), stderr.String())
	}
	if err := run([]string{"--generate-key", "--signing-key", keyPath}, &bytes.Buffer{}, &bytes.Buffer{}); err == nil {
		t.Fatal("key generation overwrote an existing key")
	}
	loadedAgain, err := loadSigningKey(keyPath)
	if err != nil || !bytes.Equal(loadedAgain, private) {
		t.Fatalf("existing signing key changed after rejected overwrite: err=%v", err)
	}
}

func TestSigningKeyLoaderRequiresPrivateRegular0600Ed25519PKCS8(t *testing.T) {
	_, validKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	validPEM := marshalPrivateKey(t, validKey)
	dir := t.TempDir()
	writeKey := func(name string, body []byte, mode os.FileMode) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, body, mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, mode); err != nil {
			t.Fatal(err)
		}
		return path
	}
	validPath := writeKey("valid.pem", validPEM, 0600)
	if loaded, err := loadSigningKey(validPath); err != nil || !bytes.Equal(loaded, validKey) {
		t.Fatalf("valid PKCS8 key rejected: err=%v", err)
	}
	wrongMode := writeKey("loose.pem", validPEM, 0644)
	if _, err := loadSigningKey(wrongMode); err == nil {
		t.Fatal("key with broad permissions was accepted")
	}
	malformed := writeKey("malformed.pem", []byte("not pem"), 0600)
	if _, err := loadSigningKey(malformed); err == nil {
		t.Fatal("malformed key was accepted")
	}
	// A valid PKCS#8 RSA key is still the wrong signing-key type.
	rsaPrivate, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	rsaDER, err := x509.MarshalPKCS8PrivateKey(rsaPrivate)
	if err != nil {
		t.Fatal(err)
	}
	wrongType := writeKey("wrong-type.pem", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: rsaDER}), 0600)
	if _, err := loadSigningKey(wrongType); err == nil {
		t.Fatal("non-Ed25519 PKCS#8 key was accepted")
	}
	symlink := filepath.Join(dir, "link.pem")
	if err := os.Symlink(validPath, symlink); err != nil {
		t.Fatal(err)
	}
	if _, err := loadSigningKey(symlink); err == nil {
		t.Fatal("symlinked key was accepted")
	}
}

func TestPrivateDataDirectoryMustBeAbsolutePrivateAndReal(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := validatePrivateDataDir(dir); err != nil {
		t.Fatalf("private data directory rejected: %v", err)
	}
	if err := os.Chmod(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := validatePrivateDataDir(dir); err == nil {
		t.Fatal("group/world accessible data directory accepted")
	}
	if err := validatePrivateDataDir("relative/data"); err == nil {
		t.Fatal("relative data directory accepted")
	}
	symlink := filepath.Join(t.TempDir(), "state-link")
	if err := os.Symlink(dir, symlink); err != nil {
		t.Fatal(err)
	}
	if err := validatePrivateDataDir(symlink); err == nil {
		t.Fatal("symlink data directory accepted")
	}
}

func TestTLSFilesRequireMatchingCertificateAndPrivateKey(t *testing.T) {
	dir := t.TempDir()
	private, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "witness.test"}, DNSNames: []string{"witness.test"}, NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, BasicConstraintsValid: true}
	certificateDER, err := x509.CreateCertificate(rand.Reader, template, template, &private.PublicKey, private)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	certPath := filepath.Join(dir, "tls.crt")
	keyPath := filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificateDER}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := validateTLSFiles(certPath, keyPath); err != nil {
		t.Fatalf("matching TLS pair rejected: %v", err)
	}
	loaded, err := loadTLSCertificate(certPath, keyPath)
	if err != nil || serverTLSConfig(loaded).MinVersion != tls.VersionTLS12 {
		t.Fatalf("TLS minimum version/config not enforced: err=%v", err)
	}
	if err := os.Chmod(keyPath, 0644); err != nil {
		t.Fatal(err)
	}
	if err := validateTLSFiles(certPath, keyPath); err == nil {
		t.Fatal("broad-mode TLS private key accepted")
	}
	if err := os.Chmod(keyPath, 0600); err != nil {
		t.Fatal(err)
	}
	certLink := filepath.Join(dir, "tls-cert-link.pem")
	keyLink := filepath.Join(dir, "tls-key-link.pem")
	if err := os.Symlink(certPath, certLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(keyPath, keyLink); err != nil {
		t.Fatal(err)
	}
	if err := validateTLSFiles(certLink, keyPath); err == nil {
		t.Fatal("symlinked TLS certificate accepted")
	}
	if err := validateTLSFiles(certPath, keyLink); err == nil {
		t.Fatal("symlinked TLS private key accepted")
	}
	other, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	otherDER, err := x509.MarshalPKCS8PrivateKey(other)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: otherDER}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := validateTLSFiles(certPath, keyPath); err == nil {
		t.Fatal("mismatched TLS key accepted")
	}
}

func TestHealthHandlerRevealsFixedReadinessOnly(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	service, err := witnessservice.Open(dir, private)
	if err != nil {
		t.Fatal(err)
	}
	handler := newHandler(service)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "https://witness.example/healthz", nil))
	if response.Code != http.StatusOK || response.Body.String() != "ready\n" || response.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("unexpected readiness response: status=%d headers=%v body=%q", response.Code, response.Header(), response.Body.String())
	}
	post := httptest.NewRecorder()
	handler.ServeHTTP(post, httptest.NewRequest(http.MethodPost, "https://witness.example/healthz", strings.NewReader("private")))
	if post.Code != http.StatusMethodNotAllowed || post.Header().Get("Allow") != "GET, HEAD" {
		t.Fatalf("health endpoint accepted unexpected method: status=%d allow=%q", post.Code, post.Header().Get("Allow"))
	}
}

func marshalPrivateKey(t *testing.T, private ed25519.PrivateKey) []byte {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}
