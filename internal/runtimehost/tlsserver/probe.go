package tlsserver

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"os"
	"strings"
)

// ProbeTrust reads the running installation's redirect policy without opening
// a second Manager (which could renew a certificate or change the public port).
// Return only a parsed, re-encoded leaf. ACME uses system roots for its domain.
func ProbeTrust(root, host string) ([]byte, error) {
	denied := errors.New("HTTPS probe configuration unavailable")
	dir, err := os.OpenRoot(root)
	if err != nil {
		return nil, denied
	}
	defer dir.Close()
	const name = "security/https.json"
	info, err := dir.Lstat(name)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > maxState {
		return nil, denied
	}
	file, err := dir.Open(name)
	if err != nil {
		return nil, denied
	}
	defer file.Close()
	b, err := io.ReadAll(io.LimitReader(file, maxState+1))
	defer clear(b)
	var saved state
	if err != nil || len(b) > maxState || json.Unmarshal(b, &saved) != nil || saved.Version != 1 || !saved.Enabled || !saved.Redirect {
		return nil, denied
	}
	hosts, err := normalizeHosts(saved.Hosts)
	if err != nil {
		return nil, denied
	}
	for _, configured := range hosts {
		if !strings.EqualFold(configured, host) {
			continue
		}
		if saved.ACME && len(hosts) == 1 && !saved.SelfSigned && saved.Certificate == "" && saved.PrivateKey == "" {
			return []byte("system-roots\n"), nil
		}
		pair, err := tls.X509KeyPair([]byte(saved.Certificate), []byte(saved.PrivateKey))
		if err != nil || saved.ACME {
			return nil, denied
		}
		leaf, err := x509.ParseCertificate(pair.Certificate[0])
		if err != nil || leaf.VerifyHostname(host) != nil {
			return nil, denied
		}
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf.Raw}), nil
	}
	return nil, denied
}
